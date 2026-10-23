#include "cspark/catalog/catalog.hpp"
#include "cspark/storage/uri.hpp"
#include <sqlite3.h>
#include <limits>
#include <memory>
#include <iomanip>
#include <sstream>
#include <set>

namespace cspark {
namespace {
void require(bool ok, const char *message) {
    if (!ok) throw std::runtime_error(std::string("catalog: ") + message);
}
void check(sqlite3 *db, int status) {
    if (status != SQLITE_OK) throw std::runtime_error(std::string("catalog database: ") + sqlite3_errmsg(db));
}
struct Database {
    sqlite3 *handle = nullptr;
    explicit Database(const std::filesystem::path &path) {
        const int status = sqlite3_open_v2(path.c_str(), &handle, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_FULLMUTEX, nullptr);
        if (status != SQLITE_OK) {
            const std::string error = handle ? sqlite3_errmsg(handle) : "allocation failure";
            sqlite3_close(handle); handle = nullptr;
            throw std::runtime_error("catalog database: " + error);
        }
        sqlite3_busy_timeout(handle, 5000);
    }
    ~Database() { sqlite3_close(handle); }
    Database(const Database &) = delete;
    void exec(const char *sql) { check(handle, sqlite3_exec(handle, sql, nullptr, nullptr, nullptr)); }
};
struct Statement {
    sqlite3 *db;
    sqlite3_stmt *stmt = nullptr;
    Statement(Database &database, const char *sql) : db(database.handle) {
        check(db, sqlite3_prepare_v2(db, sql, -1, &stmt, nullptr));
    }
    ~Statement() { sqlite3_finalize(stmt); }
    Statement(const Statement &) = delete;
    void bind(int i, const std::string &v) { check(db, sqlite3_bind_text(stmt, i, v.data(), static_cast<int>(v.size()), SQLITE_TRANSIENT)); }
    void bind(int i, int64_t v) { check(db, sqlite3_bind_int64(stmt, i, v)); }
    bool next() {
        const int result = sqlite3_step(stmt);
        if (result == SQLITE_ROW) return true;
        if (result == SQLITE_DONE) return false;
        check(db, result); return false;
    }
    std::string text(int i) { return reinterpret_cast<const char *>(sqlite3_column_text(stmt, i)); }
    int64_t number(int i) { return sqlite3_column_int64(stmt, i); }
};
struct Transaction {
    Database &db;
    bool done = false;
    Transaction(Database &database, bool write) : db(database) { db.exec(write ? "BEGIN IMMEDIATE" : "BEGIN"); }
    ~Transaction() { if (!done) sqlite3_exec(db.handle, "ROLLBACK", nullptr, nullptr, nullptr); }
    void commit() { db.exec("COMMIT"); done = true; }
};
void valid_text(const std::string &s) {
    require(!s.empty() && s.size() <= 16384 && s.find('\0') == std::string::npos, "invalid string");
}
std::string object_key(const std::string &uri) {
    valid_text(uri);
    if (uri.rfind("s3://", 0) == 0 || uri.rfind("hdfs://", 0) == 0) { validate_object_uri(uri); return uri; }
    const auto value = uri.rfind("file://", 0) == 0 ? uri.substr(7) : uri;
    const std::filesystem::path path(value);
    require(path.is_absolute() && path.lexically_normal().string() == value && path.has_filename(), "expected canonical object URI");
    return value;
}
void validate_commit(const CatalogCommit &r) {
    valid_text(r.request_id); valid_text(r.table_id); valid_text(r.name); valid_text(r.metadata_uri);
    validate_schema(r.schema);
    require(r.expected_revision >= 0 && r.expected_revision < std::numeric_limits<int64_t>::max(), "invalid expected revision");
}
std::string payload(const CatalogCommit &r) {
    std::ostringstream out;
    out << std::quoted(r.request_id) << ' ' << std::quoted(r.table_id) << ' ' << std::quoted(r.name)
        << ' ' << r.expected_revision << ' ' << std::quoted(r.metadata_uri) << ' ' << r.schema.size();
    for (const auto &f : r.schema) out << ' ' << f.id << ' ' << std::quoted(f.name) << ' '
        << static_cast<int>(f.type.kind) << ' ' << f.type.precision << ' ' << f.type.scale << ' ' << f.nullable;
    return out.str();
}
WriteState decode_state(const std::string &state) {
    if (state == "prepared") return WriteState::Prepared;
    if (state == "committed") return WriteState::Committed;
    require(state == "aborted", "invalid durable write state");
    return WriteState::Aborted;
}
void reject_fenced(Database &db, const std::string &uri) {
    Statement fence(db, "SELECT 1 FROM orphan_fences WHERE uri=?"); fence.bind(1, uri);
    if (fence.next()) throw CatalogConflict("catalog: object is permanently fenced for reclamation");
}
void validate_references(Database &db, const std::string &request_id) {
    Statement refs(db, "SELECT r.uri,w.request_id,i.state,p.sha256 FROM write_references r "
        "LEFT JOIN write_files w ON w.uri=r.uri LEFT JOIN write_intents i ON i.request_id=w.request_id "
        "LEFT JOIN published_files p ON p.uri=r.uri WHERE r.request_id=?");
    refs.bind(1, request_id);
    while (refs.next()) {
        reject_fenced(db, refs.text(0));
        if (sqlite3_column_type(refs.stmt, 1) == SQLITE_NULL) continue; // Externally registered legacy object.
        if (refs.text(1) == request_id) {
            if (sqlite3_column_type(refs.stmt, 3) == SQLITE_NULL || refs.text(3).empty())
                throw CatalogConflict("catalog: referenced owned object lacks checksum acknowledgement");
        } else if (sqlite3_column_type(refs.stmt, 2) == SQLITE_NULL || refs.text(2) != "committed") {
            throw CatalogConflict("catalog: reference belongs to uncommitted write");
        }
    }
}
CatalogSnapshot snapshot(Database &db, const std::string &id, int64_t revision) {
    Statement row(db, "SELECT name,metadata_uri FROM snapshots WHERE table_id=? AND revision=?");
    row.bind(1, id); row.bind(2, revision);
    require(row.next(), "snapshot not found");
    CatalogSnapshot result{id, row.text(0), revision, row.text(1), {}};
    Statement columns(db, "SELECT field_id,name,kind,precision,scale,nullable FROM columns WHERE table_id=? AND revision=? ORDER BY ordinal");
    columns.bind(1, id); columns.bind(2, revision);
    while (columns.next()) result.schema.push_back({static_cast<uint32_t>(columns.number(0)), columns.text(1),
        {static_cast<TypeKind>(columns.number(2)), static_cast<uint32_t>(columns.number(3)), static_cast<uint32_t>(columns.number(4))},
        columns.number(5) != 0});
    validate_schema(result.schema);
    return result;
}
}
CatalogStore::CatalogStore(std::filesystem::path database) : database_(std::move(database)) {
    require(database_.is_absolute(), "database path must be absolute");
    Database db(database_);
    db.exec("PRAGMA journal_mode=WAL");
    db.exec("PRAGMA synchronous=FULL");
    Transaction transaction(db, true);
    db.exec("CREATE TABLE IF NOT EXISTS tables(table_id TEXT PRIMARY KEY,name TEXT NOT NULL UNIQUE,revision INTEGER NOT NULL)");
    db.exec("CREATE TABLE IF NOT EXISTS snapshots(table_id TEXT NOT NULL,revision INTEGER NOT NULL,name TEXT NOT NULL,metadata_uri TEXT NOT NULL,PRIMARY KEY(table_id,revision),UNIQUE(table_id,metadata_uri))");
    db.exec("CREATE TABLE IF NOT EXISTS columns(table_id TEXT NOT NULL,revision INTEGER NOT NULL,ordinal INTEGER NOT NULL,field_id INTEGER NOT NULL,name TEXT NOT NULL,kind INTEGER NOT NULL,precision INTEGER NOT NULL,scale INTEGER NOT NULL,nullable INTEGER NOT NULL,PRIMARY KEY(table_id,revision,ordinal))");
    db.exec("CREATE TABLE IF NOT EXISTS commits(request_id TEXT PRIMARY KEY,table_id TEXT NOT NULL,revision INTEGER NOT NULL)");
    db.exec("CREATE TABLE IF NOT EXISTS write_intents(request_id TEXT PRIMARY KEY,payload TEXT NOT NULL,state TEXT NOT NULL CHECK(state IN ('prepared','committed','aborted')))");
    db.exec("CREATE TABLE IF NOT EXISTS write_files(uri TEXT PRIMARY KEY,request_id TEXT NOT NULL)");
    db.exec("CREATE INDEX IF NOT EXISTS write_files_owner ON write_files(request_id)");
    db.exec("CREATE TABLE IF NOT EXISTS reference_sets(request_id TEXT PRIMARY KEY)");
    db.exec("CREATE TABLE IF NOT EXISTS write_references(request_id TEXT NOT NULL,uri TEXT NOT NULL,PRIMARY KEY(request_id,uri))");
    db.exec("CREATE INDEX IF NOT EXISTS references_uri ON write_references(uri)");
    db.exec("CREATE TABLE IF NOT EXISTS snapshot_reference_sets(table_id TEXT NOT NULL,revision INTEGER NOT NULL,PRIMARY KEY(table_id,revision))");
    db.exec("CREATE TABLE IF NOT EXISTS snapshot_references(table_id TEXT NOT NULL,revision INTEGER NOT NULL,uri TEXT NOT NULL,PRIMARY KEY(table_id,revision,uri))");
    db.exec("CREATE INDEX IF NOT EXISTS snapshot_references_uri ON snapshot_references(uri)");
    db.exec("CREATE TABLE IF NOT EXISTS catalog_settings(name TEXT PRIMARY KEY,value INTEGER NOT NULL)");
    db.exec("CREATE TABLE IF NOT EXISTS orphan_fences(uri TEXT PRIMARY KEY,request_id TEXT NOT NULL,bytes INTEGER NOT NULL,sha256 TEXT NOT NULL)");
    db.exec("CREATE TABLE IF NOT EXISTS published_files(uri TEXT PRIMARY KEY,bytes INTEGER NOT NULL CHECK(bytes>=0))");
    bool has_digest = false;
    { Statement fields(db, "PRAGMA table_info(published_files)");
      while (fields.next()) if (fields.text(1) == "sha256") has_digest = true; }
    if (!has_digest) db.exec("ALTER TABLE published_files ADD COLUMN sha256 TEXT NOT NULL DEFAULT ''");
    transaction.commit();
}
CatalogSnapshot CatalogStore::commit(const CatalogCommit &request) const {
    validate_commit(request);
    Database db(database_);
    db.exec("PRAGMA synchronous=FULL");
    Transaction transaction(db, true);
    Statement previous(db, "SELECT table_id,revision FROM commits WHERE request_id=?");
    previous.bind(1, request.request_id);
    if (previous.next()) {
        const auto result = snapshot(db, previous.text(0), previous.number(1));
        if (result.table_id != request.table_id || result.name != request.name || result.revision != request.expected_revision + 1 ||
            result.metadata_uri != request.metadata_uri || result.schema != request.schema)
            throw CatalogConflict("catalog: request ID reused with a different payload");
        transaction.commit(); return result;
    }
    reject_fenced(db, object_key(request.metadata_uri));
    Statement strict(db, "SELECT 1 FROM catalog_settings WHERE name='indexed_commits' AND value=1");
    if (strict.next()) {
        Statement sealed(db, "SELECT 1 FROM reference_sets WHERE request_id=?"); sealed.bind(1, request.request_id);
        if (!sealed.next()) throw CatalogConflict("catalog: reclamation requires sealed references for every new commit");
    }
    Statement owner(db, "SELECT request_id FROM write_files WHERE uri=?");
    owner.bind(1, object_key(request.metadata_uri));
    if (owner.next() && owner.text(0) != request.request_id)
        throw CatalogConflict("catalog: metadata object belongs to another write");
    Statement intent(db, "SELECT payload,state FROM write_intents WHERE request_id=?");
    intent.bind(1, request.request_id);
    if (intent.next()) {
        if (intent.text(0) != payload(request)) throw CatalogConflict("catalog: write intent payload mismatch");
        if (decode_state(intent.text(1)) != WriteState::Prepared)
            throw CatalogConflict("catalog: write is not prepared");
    }
    validate_references(db, request.request_id);
    Statement current(db, "SELECT table_id,revision FROM tables WHERE name=?");
    current.bind(1, request.name);
    const bool exists = current.next();
    if (exists ? current.text(0) != request.table_id || current.number(1) != request.expected_revision : request.expected_revision != 0)
        throw CatalogRevisionConflict("catalog: table identity or revision conflict");
    if (!exists) {
        Statement identity(db, "SELECT name FROM tables WHERE table_id=?"); identity.bind(1, request.table_id);
        if (identity.next()) throw CatalogConflict("catalog: table ID already registered");
    }
    Statement reused(db, "SELECT revision FROM snapshots WHERE table_id=? AND metadata_uri=?");
    reused.bind(1, request.table_id); reused.bind(2, request.metadata_uri);
    if (reused.next()) throw CatalogConflict("catalog: metadata URI must identify a new immutable object");
    const int64_t revision = request.expected_revision + 1;
    Statement insert(db, "INSERT INTO snapshots VALUES(?,?,?,?)");
    insert.bind(1, request.table_id); insert.bind(2, revision); insert.bind(3, request.name); insert.bind(4, request.metadata_uri); insert.next();
    for (size_t i = 0; i < request.schema.size(); ++i) {
        const auto &column = request.schema[i];
        Statement field(db, "INSERT INTO columns VALUES(?,?,?,?,?,?,?,?,?)");
        field.bind(1, request.table_id); field.bind(2, revision); field.bind(3, static_cast<int64_t>(i));
        field.bind(4, column.id); field.bind(5, column.name); field.bind(6, static_cast<int64_t>(column.type.kind));
        field.bind(7, column.type.precision); field.bind(8, column.type.scale); field.bind(9, column.nullable); field.next();
    }
    Statement pointer(db, exists ? "UPDATE tables SET revision=? WHERE table_id=? AND name=?" : "INSERT INTO tables(revision,table_id,name) VALUES(?,?,?)");
    pointer.bind(1, revision); pointer.bind(2, request.table_id); pointer.bind(3, request.name); pointer.next();
    Statement record(db, "INSERT INTO commits VALUES(?,?,?)");
    record.bind(1, request.request_id); record.bind(2, request.table_id); record.bind(3, revision); record.next();
    Statement finalized(db, "UPDATE write_intents SET state='committed' WHERE request_id=?");
    finalized.bind(1, request.request_id); finalized.next();
    Statement sealed(db, "SELECT 1 FROM reference_sets WHERE request_id=?"); sealed.bind(1, request.request_id);
    if (sealed.next()) {
        Statement refs(db, "INSERT INTO snapshot_references SELECT ?,?,uri FROM write_references WHERE request_id=?");
        refs.bind(1, request.table_id); refs.bind(2, revision); refs.bind(3, request.request_id); refs.next();
        Statement mark(db, "INSERT INTO snapshot_reference_sets VALUES(?,?)");
        mark.bind(1, request.table_id); mark.bind(2, revision); mark.next();
    }
    transaction.commit();
    return {request.table_id, request.name, revision, request.metadata_uri, request.schema};
}
WriteState CatalogStore::begin_write(const CatalogCommit &request) const {
    validate_commit(request);
    Database db(database_); db.exec("PRAGMA synchronous=FULL"); Transaction transaction(db, true);
    Statement intent(db, "SELECT payload,state FROM write_intents WHERE request_id=?");
    intent.bind(1, request.request_id);
    if (intent.next()) {
        if (intent.text(0) != payload(request)) throw CatalogConflict("catalog: write intent payload mismatch");
        const auto state = decode_state(intent.text(1)); transaction.commit(); return state;
    }
    // A historical commit may predate the intent API; exact retries remain valid.
    Statement committed(db, "SELECT table_id,revision FROM commits WHERE request_id=?");
    committed.bind(1, request.request_id);
    if (committed.next()) {
        const auto old = snapshot(db, committed.text(0), committed.number(1));
        if (old.table_id != request.table_id || old.name != request.name || old.revision != request.expected_revision + 1 ||
            old.metadata_uri != request.metadata_uri || old.schema != request.schema)
            throw CatalogConflict("catalog: request ID reused with a different payload");
        transaction.commit(); return WriteState::Committed;
    }
    Statement current(db, "SELECT table_id,revision FROM tables WHERE name=?"); current.bind(1, request.name);
    const bool exists = current.next();
    if (exists ? current.text(0) != request.table_id || current.number(1) != request.expected_revision : request.expected_revision != 0)
        throw CatalogRevisionConflict("catalog: table identity or revision conflict");
    if (!exists) {
        Statement identity(db, "SELECT name FROM tables WHERE table_id=?"); identity.bind(1, request.table_id);
        if (identity.next()) throw CatalogConflict("catalog: table ID already registered");
    }
    Statement insert(db, "INSERT INTO write_intents VALUES(?,?,'prepared')");
    insert.bind(1, request.request_id); insert.bind(2, payload(request)); insert.next();
    transaction.commit(); return WriteState::Prepared;
}
WriteState CatalogStore::rebase_write(const CatalogCommit &previous, const CatalogCommit &next) const {
    validate_commit(previous); validate_commit(next);
    require(previous.request_id == next.request_id && previous.table_id == next.table_id &&
            previous.name == next.name && previous.schema == next.schema &&
            previous.expected_revision > 0 && next.expected_revision > previous.expected_revision &&
            previous.metadata_uri != next.metadata_uri, "invalid candidate transition");
    Database db(database_); db.exec("PRAGMA synchronous=FULL"); Transaction transaction(db, true);
    Statement intent(db, "SELECT payload,state FROM write_intents WHERE request_id=?");
    intent.bind(1, previous.request_id);
    const bool exists = intent.next();
    if (exists && intent.text(0) == payload(next)) {
        const auto state = decode_state(intent.text(1)); transaction.commit(); return state;
    }
    if (exists && (intent.text(0) != payload(previous) || decode_state(intent.text(1)) != WriteState::Prepared))
        throw CatalogConflict("catalog: candidate transition is fenced");
    Statement committed(db, "SELECT 1 FROM commits WHERE request_id=?"); committed.bind(1, previous.request_id);
    if (committed.next()) throw CatalogConflict("catalog: committed candidate cannot change");
    // The new base was validated by the format layer. Head may advance again;
    // commit still checks its exact revision and only a later explicit CAS may retry.
    Statement current(db, "SELECT table_id,revision FROM tables WHERE name=?"); current.bind(1, next.name);
    if (!current.next() || current.text(0) != next.table_id || current.number(1) < next.expected_revision)
        throw CatalogConflict("catalog: candidate base does not exist");
    const auto base = snapshot(db, next.table_id, next.expected_revision);
    if (base.name != next.name || base.schema != next.schema)
        throw CatalogConflict("catalog: candidate base schema or name changed");
    reject_fenced(db, object_key(next.metadata_uri));
    Statement update(db, exists ? "UPDATE write_intents SET payload=? WHERE request_id=?" :
                                    "INSERT INTO write_intents(payload,request_id,state) VALUES(?,?,'prepared')");
    update.bind(1, payload(next)); update.bind(2, next.request_id); update.next();
    Statement refs(db, "DELETE FROM write_references WHERE request_id=?"); refs.bind(1, next.request_id); refs.next();
    Statement seal(db, "DELETE FROM reference_sets WHERE request_id=?"); seal.bind(1, next.request_id); seal.next();
    transaction.commit(); return WriteState::Prepared;
}
std::optional<CatalogCommit> CatalogStore::write_request(const std::string &request_id) const {
    valid_text(request_id); Database db(database_);
    Statement intent(db, "SELECT payload FROM write_intents WHERE request_id=?"); intent.bind(1, request_id);
    if (!intent.next()) return {};
    std::istringstream in(intent.text(0)); CatalogCommit r; size_t count = 0;
    require(bool(in >> std::quoted(r.request_id) >> std::quoted(r.table_id) >> std::quoted(r.name) >>
                 r.expected_revision >> std::quoted(r.metadata_uri) >> count) && count <= 10000, "invalid stored request");
    for (size_t i = 0; i < count; ++i) {
        ColumnField f; int kind;
        require(bool(in >> f.id >> std::quoted(f.name) >> kind >> f.type.precision >> f.type.scale >> f.nullable),
                "invalid stored field");
        f.type.kind = static_cast<TypeKind>(kind); r.schema.push_back(std::move(f));
    }
    in >> std::ws; require(in.eof() && payload(r) == intent.text(0), "noncanonical stored request");
    validate_commit(r); return r;
}
WriteState CatalogStore::abort_write(const CatalogCommit &request) const {
    validate_commit(request);
    Database db(database_); db.exec("PRAGMA synchronous=FULL"); Transaction transaction(db, true);
    Statement intent(db, "SELECT payload,state FROM write_intents WHERE request_id=?");
    intent.bind(1, request.request_id);
    const bool exists = intent.next();
    if (exists && intent.text(0) != payload(request))
        throw CatalogConflict("catalog: abort request payload mismatch");
    Statement committed(db, "SELECT table_id,revision FROM commits WHERE request_id=?");
    committed.bind(1, request.request_id);
    if (committed.next()) {
        const auto old = snapshot(db, committed.text(0), committed.number(1));
        if (old.table_id != request.table_id || old.name != request.name ||
            old.revision != request.expected_revision + 1 || old.metadata_uri != request.metadata_uri ||
            old.schema != request.schema)
            throw CatalogConflict("catalog: abort identity belongs to another commit");
        transaction.commit(); return WriteState::Committed;
    }
    if (exists) {
        require(decode_state(intent.text(1)) != WriteState::Committed, "committed intent missing receipt");
        Statement update(db, "UPDATE write_intents SET state='aborted' WHERE request_id=?");
        update.bind(1, request.request_id); update.next();
    } else {
        Statement insert(db, "INSERT INTO write_intents VALUES(?,?,'aborted')");
        insert.bind(1, request.request_id); insert.bind(2, payload(request)); insert.next();
    }
    transaction.commit(); return WriteState::Aborted;
}
WriteState CatalogStore::abort_write(const std::string &request_id) const {
    valid_text(request_id);
    Database db(database_); db.exec("PRAGMA synchronous=FULL"); Transaction transaction(db, true);
    Statement committed(db, "SELECT 1 FROM commits WHERE request_id=?"); committed.bind(1, request_id);
    if (committed.next()) { transaction.commit(); return WriteState::Committed; }
    Statement intent(db, "SELECT state FROM write_intents WHERE request_id=?"); intent.bind(1, request_id);
    require(intent.next(), "unknown write intent; abort not confirmed");
    const auto state = decode_state(intent.text(0));
    require(state != WriteState::Committed, "committed intent missing commit record");
    Statement update(db, "UPDATE write_intents SET state='aborted' WHERE request_id=?"); update.bind(1, request_id); update.next();
    transaction.commit(); return WriteState::Aborted;
}
std::optional<WriteState> CatalogStore::write_state(const std::string &request_id) const {
    valid_text(request_id);
    Database db(database_); Transaction transaction(db, false);
    Statement committed(db, "SELECT 1 FROM commits WHERE request_id=?"); committed.bind(1, request_id);
    if (committed.next()) { transaction.commit(); return WriteState::Committed; }
    Statement intent(db, "SELECT state FROM write_intents WHERE request_id=?"); intent.bind(1, request_id);
    std::optional<WriteState> result;
    if (intent.next()) result = decode_state(intent.text(0));
    transaction.commit(); return result;
}
void CatalogStore::reserve_files(const std::string &request_id, const std::vector<std::string> &uris) const {
    valid_text(request_id);
    require(!uris.empty() && uris.size() <= 10000, "invalid reservation count");
    std::set<std::string> keys;
    for (const auto &uri : uris) require(keys.insert(object_key(uri)).second, "duplicate reserved URI");
    Database db(database_); db.exec("PRAGMA synchronous=FULL"); Transaction transaction(db, true);
    Statement intent(db, "SELECT state FROM write_intents WHERE request_id=?"); intent.bind(1, request_id);
    require(intent.next(), "unknown write intent");
    const auto state = decode_state(intent.text(0));
    for (const auto &key : keys) {
        reject_fenced(db, key);
        Statement owner(db, "SELECT request_id FROM write_files WHERE uri=?"); owner.bind(1, key);
        if (owner.next()) {
            if (owner.text(0) != request_id) throw CatalogConflict("catalog: object belongs to another write");
            continue; // Exact replay is safe even after termination.
        }
        if (state != WriteState::Prepared) throw CatalogConflict("catalog: cannot add files to terminated write");
        Statement published(db, "SELECT 1 FROM snapshots WHERE metadata_uri=? OR metadata_uri=?");
        published.bind(1, key); published.bind(2, key.front() == '/' ? "file://" + key : key);
        if (published.next()) throw CatalogConflict("catalog: metadata object already published");
        Statement referenced(db, "SELECT 1 FROM write_references r JOIN write_intents i ON i.request_id=r.request_id "
            "WHERE r.uri=? AND i.state IN ('prepared','committed') LIMIT 1"); referenced.bind(1, key);
        if (referenced.next()) throw CatalogConflict("catalog: object already protected by references");
        Statement historical(db, "SELECT 1 FROM snapshot_references WHERE uri=? LIMIT 1"); historical.bind(1, key);
        if (historical.next()) throw CatalogConflict("catalog: object already protected by historical references");
        Statement insert(db, "INSERT INTO write_files VALUES(?,?)"); insert.bind(1, key); insert.bind(2, request_id); insert.next();
    }
    Statement count(db, "SELECT COUNT(*),COALESCE(SUM(length(CAST(uri AS BLOB))),0) FROM write_files WHERE request_id=?"); count.bind(1, request_id); count.next();
    require(count.number(0) <= 10000 && count.number(1) <= 1024 * 1024, "write file limit exceeded");
    transaction.commit();
}
std::vector<std::string> CatalogStore::owned_files(const std::string &request_id) const {
    valid_text(request_id);
    Database db(database_); Transaction transaction(db, false);
    Statement intent(db, "SELECT 1 FROM write_intents WHERE request_id=?"); intent.bind(1, request_id);
    require(intent.next(), "unknown write intent");
    Statement files(db, "SELECT uri FROM write_files WHERE request_id=? ORDER BY uri"); files.bind(1, request_id);
    std::vector<std::string> result;
    while (files.next()) result.push_back(files.text(0));
    transaction.commit(); return result;
}
void CatalogStore::record_published_file(const std::string &request_id, const PublishedFile &file) const {
    valid_text(request_id); const auto key = object_key(file.uri);
    require(file.bytes >= 0, "invalid published file size");
    require(file.sha256.empty() || (file.sha256.size() == 64 &&
        file.sha256.find_first_not_of("0123456789abcdef") == std::string::npos), "invalid SHA-256");
    Database db(database_); db.exec("PRAGMA synchronous=FULL"); Transaction transaction(db, true);
    Statement owner(db, "SELECT request_id FROM write_files WHERE uri=?"); owner.bind(1, key);
    if (!owner.next() || owner.text(0) != request_id) throw CatalogConflict("catalog: publication requires owned reservation");
    Statement previous(db, "SELECT bytes,sha256 FROM published_files WHERE uri=?"); previous.bind(1, key);
    if (previous.next()) {
        if (previous.number(0) != file.bytes || previous.text(1) != file.sha256) throw CatalogConflict("catalog: publication receipt changed");
        transaction.commit(); return;
    }
    Statement intent(db, "SELECT state FROM write_intents WHERE request_id=?"); intent.bind(1, request_id);
    require(intent.next(), "unknown write intent");
    if (decode_state(intent.text(0)) != WriteState::Prepared)
        throw CatalogConflict("catalog: cannot add publication receipt to terminated write");
    Statement insert(db, "INSERT INTO published_files(uri,bytes,sha256) VALUES(?,?,?)"); insert.bind(1, key); insert.bind(2, file.bytes); insert.bind(3, file.sha256); insert.next();
    transaction.commit();
}
std::vector<PublishedFile> CatalogStore::published_files(const std::string &request_id) const {
    valid_text(request_id); Database db(database_); Transaction transaction(db, false);
    Statement intent(db, "SELECT 1 FROM write_intents WHERE request_id=?"); intent.bind(1, request_id);
    require(intent.next(), "unknown write intent");
    Statement files(db, "SELECT p.uri,p.bytes,p.sha256 FROM published_files p JOIN write_files w ON w.uri=p.uri WHERE w.request_id=? ORDER BY p.uri");
    files.bind(1, request_id); std::vector<PublishedFile> result;
    while (files.next()) result.push_back({files.text(0), files.number(1), files.text(2)});
    transaction.commit(); return result;
}
void CatalogStore::seal_references(const std::string &request_id, const std::vector<std::string> &uris) const {
    valid_text(request_id); require(!uris.empty() && uris.size() <= 10000, "invalid reference count");
    std::set<std::string> keys; size_t bytes = 0;
    for (const auto &uri : uris) {
        const auto key = object_key(uri); bytes += key.size();
        require(keys.insert(key).second && bytes <= 1024 * 1024, "duplicate reference or size limit exceeded");
    }
    Database db(database_); db.exec("PRAGMA synchronous=FULL"); Transaction transaction(db, true);
    Statement intent(db, "SELECT payload,state FROM write_intents WHERE request_id=?"); intent.bind(1, request_id);
    require(intent.next(), "unknown write intent");
    Statement sealed(db, "SELECT 1 FROM reference_sets WHERE request_id=?"); sealed.bind(1, request_id);
    if (sealed.next()) {
        std::set<std::string> previous;
        Statement refs(db, "SELECT uri FROM write_references WHERE request_id=?"); refs.bind(1, request_id);
        while (refs.next()) previous.insert(refs.text(0));
        if (keys != previous) throw CatalogConflict("catalog: sealed references changed");
        transaction.commit(); return;
    }
    if (decode_state(intent.text(1)) != WriteState::Prepared) throw CatalogConflict("catalog: cannot seal terminated write");
    std::istringstream in(intent.text(0)); std::string id, table, name, metadata; int64_t revision;
    require(bool(in >> std::quoted(id) >> std::quoted(table) >> std::quoted(name) >> revision >> std::quoted(metadata)),
        "invalid stored intent payload");
    if (!keys.count(object_key(metadata))) throw CatalogConflict("catalog: reference set omits commit metadata");
    Statement owner(db, "SELECT request_id FROM write_files WHERE uri=?"); owner.bind(1, object_key(metadata));
    if (!owner.next() || owner.text(0) != request_id) throw CatalogConflict("catalog: metadata requires own reservation");
    for (const auto &key : keys) {
        Statement add(db, "INSERT INTO write_references VALUES(?,?)"); add.bind(1, request_id); add.bind(2, key); add.next();
    }
    validate_references(db, request_id);
    Statement mark(db, "INSERT INTO reference_sets VALUES(?)"); mark.bind(1, request_id); mark.next();
    transaction.commit();
}
std::optional<std::vector<std::string>> CatalogStore::references(const std::string &request_id) const {
    valid_text(request_id); Database db(database_); Transaction transaction(db, false);
    Statement intent(db, "SELECT 1 FROM write_intents WHERE request_id=?"); intent.bind(1, request_id);
    require(intent.next(), "unknown write intent");
    Statement sealed(db, "SELECT 1 FROM reference_sets WHERE request_id=?"); sealed.bind(1, request_id);
    std::optional<std::vector<std::string>> result;
    if (sealed.next()) {
        result.emplace(); Statement refs(db, "SELECT uri FROM write_references WHERE request_id=? ORDER BY uri"); refs.bind(1, request_id);
        while (refs.next()) result->push_back(refs.text(0));
    }
    transaction.commit(); return result;
}
void CatalogStore::backfill_references(const std::string &table_id, int64_t revision, const std::string &metadata_uri,
    const std::vector<std::string> &uris) const {
    valid_text(table_id); require(revision > 0, "invalid snapshot revision");
    const auto metadata = object_key(metadata_uri);
    require(!uris.empty() && uris.size() <= 10000, "invalid reference count");
    std::set<std::string> keys; size_t bytes = 0;
    for (const auto &uri : uris) {
        const auto key = object_key(uri); bytes += key.size();
        require(keys.insert(key).second && bytes <= 1024 * 1024, "duplicate reference or size limit exceeded");
    }
    if (!keys.count(metadata)) throw CatalogConflict("catalog: backfill omits metadata");
    Database db(database_); db.exec("PRAGMA synchronous=FULL"); Transaction transaction(db, true);
    Statement record(db, "SELECT metadata_uri FROM snapshots WHERE table_id=? AND revision=?");
    record.bind(1, table_id); record.bind(2, revision);
    require(record.next(), "snapshot not found");
    if (object_key(record.text(0)) != metadata) throw CatalogConflict("catalog: backfill metadata mismatch");
    Statement sealed(db, "SELECT 1 FROM snapshot_reference_sets WHERE table_id=? AND revision=?");
    sealed.bind(1, table_id); sealed.bind(2, revision);
    if (sealed.next()) {
        std::set<std::string> previous;
        Statement refs(db, "SELECT uri FROM snapshot_references WHERE table_id=? AND revision=?");
        refs.bind(1, table_id); refs.bind(2, revision); while (refs.next()) previous.insert(refs.text(0));
        if (keys != previous) throw CatalogConflict("catalog: historical references changed");
        transaction.commit(); return;
    }
    for (const auto &key : keys) {
        reject_fenced(db, key);
        Statement owner(db, "SELECT i.state FROM write_files w JOIN write_intents i ON i.request_id=w.request_id WHERE w.uri=?");
        owner.bind(1, key);
        if (owner.next() && owner.text(0) != "committed")
            throw CatalogConflict("catalog: historical reference belongs to uncommitted write");
        Statement add(db, "INSERT INTO snapshot_references VALUES(?,?,?)");
        add.bind(1, table_id); add.bind(2, revision); add.bind(3, key); add.next();
    }
    Statement mark(db, "INSERT INTO snapshot_reference_sets VALUES(?,?)");
    mark.bind(1, table_id); mark.bind(2, revision); mark.next();
    transaction.commit();
}
std::optional<std::vector<std::string>> CatalogStore::snapshot_references(const std::string &table_id, int64_t revision) const {
    valid_text(table_id); require(revision > 0, "invalid snapshot revision");
    Database db(database_); Transaction transaction(db, false);
    Statement snapshot(db, "SELECT 1 FROM snapshots WHERE table_id=? AND revision=?");
    snapshot.bind(1, table_id); snapshot.bind(2, revision); require(snapshot.next(), "snapshot not found");
    Statement sealed(db, "SELECT 1 FROM snapshot_reference_sets WHERE table_id=? AND revision=?");
    sealed.bind(1, table_id); sealed.bind(2, revision);
    std::optional<std::vector<std::string>> result;
    if (sealed.next()) {
        result.emplace(); Statement refs(db, "SELECT uri FROM snapshot_references WHERE table_id=? AND revision=? ORDER BY uri");
        refs.bind(1, table_id); refs.bind(2, revision); while (refs.next()) result->push_back(refs.text(0));
    }
    transaction.commit(); return result;
}
std::vector<PublishedFile> CatalogStore::fence_orphan_files(const std::string &request_id) const {
    valid_text(request_id); Database db(database_); db.exec("PRAGMA synchronous=FULL"); Transaction transaction(db, true);
    Statement intent(db, "SELECT state FROM write_intents WHERE request_id=?"); intent.bind(1, request_id);
    require(intent.next(), "unknown write intent");
    if (decode_state(intent.text(0)) != WriteState::Aborted)
        throw CatalogConflict("catalog: only aborted writes may be reclaimed");
    Statement unknown(db, "SELECT 1 FROM snapshots s LEFT JOIN snapshot_reference_sets r "
        "ON s.table_id=r.table_id AND s.revision=r.revision WHERE r.table_id IS NULL LIMIT 1");
    if (unknown.next()) throw CatalogConflict("catalog: unindexed historical snapshots block reclamation");
    // This gate and all fences share the same write transaction as commit and
    // reference registration. Future legacy/untracked commits cannot bypass it.
    db.exec("INSERT OR REPLACE INTO catalog_settings VALUES('indexed_commits',1)");
    Statement files(db, "SELECT w.uri,p.bytes,p.sha256 FROM write_files w JOIN published_files p ON p.uri=w.uri "
        "WHERE w.request_id=? AND length(p.sha256)=64 ORDER BY w.uri"); files.bind(1, request_id);
    std::vector<PublishedFile> result;
    while (files.next()) {
        const auto uri = files.text(0);
        Statement live(db, "SELECT 1 FROM snapshot_references WHERE uri=? UNION ALL "
            "SELECT 1 FROM write_references r JOIN write_intents i ON i.request_id=r.request_id "
            "WHERE r.uri=? AND i.state IN ('prepared','committed') LIMIT 1"); live.bind(1, uri); live.bind(2, uri);
        if (live.next()) continue;
        Statement insert(db, "INSERT OR IGNORE INTO orphan_fences VALUES(?,?,?,?)");
        insert.bind(1, uri); insert.bind(2, request_id); insert.bind(3, files.number(1)); insert.bind(4, files.text(2)); insert.next();
        result.push_back({uri, files.number(1), files.text(2)});
    }
    transaction.commit(); return result;
}
CatalogSnapshot CatalogStore::load(const std::string &name, std::optional<int64_t> revision) const {
    valid_text(name);
    Database db(database_); Transaction transaction(db, false);
    Statement table(db, "SELECT table_id,revision FROM tables WHERE name=?"); table.bind(1, name);
    require(table.next(), "table not found");
    auto result = snapshot(db, table.text(0), revision.value_or(table.number(1)));
    transaction.commit(); return result;
}
std::optional<CatalogSnapshot> CatalogStore::committed(const std::string &request_id) const {
    valid_text(request_id);
    Database db(database_); Transaction transaction(db, false);
    Statement record(db, "SELECT table_id,revision FROM commits WHERE request_id=?"); record.bind(1, request_id);
    std::optional<CatalogSnapshot> result;
    if (record.next()) result = snapshot(db, record.text(0), record.number(1));
    transaction.commit(); return result;
}
} // namespace cspark
