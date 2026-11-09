#include "cspark/transaction/internal.hpp"
#include "cspark/table/table.hpp"
#include "cspark/common/log_record.hpp"
#include <condition_variable>
#include <mutex>
#include "cspark/executor/executor.hpp"
#include <algorithm>
#include <charconv>
#include <fstream>
#include <iomanip>
#include <set>
#include <sstream>
#include <system_error>
#include <cerrno>
#include <chrono>
#include <thread>
#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>

namespace cspark {
namespace fs = std::filesystem;
namespace {
void require(bool ok, const char *why) {
    if (!ok) throw std::invalid_argument(std::string("internal transaction: ") + why);
}
void identifier(const std::string &s) {
    require(!s.empty() && s.size() <= 128 && std::all_of(s.begin(), s.end(), [](char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
               (c >= '0' && c <= '9') || c == '_' || c == '-';
    }), "invalid operation/query identity");
}
void sync_directory(const fs::path &p) {
    int fd = ::open(p.c_str(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0) throw std::system_error(errno, std::generic_category(), "open internal directory");
    int rc;
    do { rc = ::fsync(fd); } while (rc < 0 && errno == EINTR);
    int saved = errno; ::close(fd);
    if (rc < 0) throw std::system_error(saved, std::generic_category(), "sync internal directory");
}
void directory(const fs::path &p) {
    fs::create_directory(p);
    require(fs::is_directory(p) && !fs::is_symlink(p), "warehouse directory is not a stable directory");
    sync_directory(p); sync_directory(p.parent_path());
}
struct Lock {
    int fd;
    explicit Lock(const fs::path &dir) {
        fd = ::open((dir / "operation.lock").c_str(), O_RDWR | O_CREAT | O_NOFOLLOW | O_CLOEXEC, 0600);
        if (fd < 0) throw std::system_error(errno, std::generic_category(), "open internal operation lock");
        int rc;
        do { rc = ::flock(fd, LOCK_EX); } while (rc < 0 && errno == EINTR);
        if (rc < 0) { int saved = errno; ::close(fd); throw std::system_error(saved, std::generic_category(), "lock internal operation"); }
    }
    ~Lock() { ::close(fd); }
};
fs::path operation_path(const fs::path &root, const std::string &operation) {
    identifier(operation);
    const auto p = root / "operations" / operation;
    require(!fs::is_symlink(p), "operation directory is a symlink");
    return p;
}
bool same(const FileFingerprint &a, const FileFingerprint &b) {
    return a.bytes == b.bytes && a.sha256 == b.sha256;
}
void immutable_text(const fs::path &dest, const std::string &text) {
    if (fs::exists(dest)) {
        fingerprint_local_file(dest); // Reject symlink/nonregular input before opening.
        require(LocalFileIO{}.read_metadata(dest.string()) == text, "immutable journal/metadata changed");
        sync_directory(dest.parent_path());
        return;
    }
    auto pattern = (dest.parent_path() / ".internal-text-XXXXXX").string();
    int fd = ::mkstemp(pattern.data());
    if (fd < 0) throw std::system_error(errno, std::generic_category(), "stage internal metadata");
    ::close(fd);
    struct Remove { fs::path p; ~Remove() { std::error_code ec; fs::remove(p, ec); } } remove{pattern};
    std::ofstream out(pattern, std::ios::binary | std::ios::trunc);
    out.exceptions(std::ios::badbit | std::ios::failbit);
    out << text; out.close();
    publish_local_file(pattern, dest);
}
struct Journal {
    InternalWriteMode mode;
    std::string query;
    InternalSnapshot candidate;
    std::vector<InternalSelectedFile> selected;
    unsigned round = 0;
};
std::string encode(const Journal &j) {
    std::ostringstream out;
    out << "CSPARK_INTERNAL_WRITE 1 " << static_cast<int>(j.mode) << ' ' << std::quoted(j.query) << '\n'
        << std::quoted(encode_internal_snapshot(j.candidate)) << '\n' << j.selected.size() << '\n';
    for (const auto &f : j.selected)
        out << f.identity.stage_id << ' ' << f.identity.task_id << ' ' << f.identity.attempt_id << ' '
            << std::quoted(f.file.path) << ' ' << f.file.rows << ' ' << f.file.fingerprint.bytes << ' '
            << std::quoted(f.file.fingerprint.sha256) << '\n';
    auto text = out.str();
    require(text.size() <= 8 * 1024 * 1024, "journal too large");
    return text;
}
std::vector<InternalDataFile> selected_files(const fs::path &dir, const Journal &j) {
    std::vector<InternalDataFile> files;
    for (size_t i = 0; i < j.selected.size(); ++i) {
        auto file = j.selected[i].file; file.path = (dir / ("data-" + std::to_string(i) + ".parquet")).string();
        files.push_back(std::move(file));
    }
    return files;
}
std::vector<InternalManifest> new_manifests(const fs::path &dir, const Journal &j) {
    const auto files = selected_files(dir, j); std::vector<InternalManifest> manifests;
    for (size_t offset = 0; offset < files.size(); offset += 512) {
        const auto end = std::min(offset + 512, files.size());
        manifests.push_back({j.candidate.table_id, {files.begin() + offset, files.begin() + end}});
    }
    return manifests;
}
std::vector<InternalManifestRef> new_manifest_refs(const fs::path &dir, const Journal &j) {
    const auto manifests = new_manifests(dir, j); std::vector<InternalManifestRef> refs;
    for (size_t i = 0; i < manifests.size(); ++i)
        refs.push_back(describe_internal_manifest((dir / ("manifest-" + std::to_string(i) + ".txt")).string(), manifests[i]));
    return refs;
}
void validate_manifest_tail(const fs::path &dir, const Journal &j) {
    const auto own = new_manifest_refs(dir, j);
    require(j.candidate.files.empty() && own.size() <= j.candidate.manifests.size(), "invalid manifest candidate");
    require(std::equal(own.rbegin(), own.rend(), j.candidate.manifests.rbegin()), "selected manifests changed");
    require(j.mode == InternalWriteMode::Append || own.size() == j.candidate.manifests.size(), "non-append inherited manifests");
}
Journal load(const fs::path &dir) {
    const auto text = LocalFileIO{}.read_metadata((dir / "operation.txt").string());
    std::istringstream in(text);
    std::string magic, candidate;
    int version = 0, mode = -1;
    Journal j;
    size_t count = 0;
    require(bool(in >> magic >> version >> mode >> std::quoted(j.query) >> std::quoted(candidate) >> count) &&
            magic == "CSPARK_INTERNAL_WRITE" && version == 1 && mode >= 0 && mode <= 2 && count <= 10000,
            "invalid operation journal");
    j.mode = static_cast<InternalWriteMode>(mode);
    j.candidate = decode_internal_snapshot(candidate);
    for (size_t i = 0; i < count; ++i) {
        InternalSelectedFile f;
        f.identity.query_id = j.query;
        require(bool(in >> f.identity.stage_id >> f.identity.task_id >> f.identity.attempt_id >>
                std::quoted(f.file.path) >> f.file.rows >> f.file.fingerprint.bytes >>
                std::quoted(f.file.fingerprint.sha256)), "invalid selected file journal");
        j.selected.push_back(std::move(f));
    }
    in >> std::ws;
    require(in.eof() && encode(j) == text, "noncanonical operation journal");
    identifier(j.query);
    require(j.candidate.operation == dir.filename().string(), "journal operation mismatch");
    if (j.candidate.version == 1)
        require(j.selected.size() <= j.candidate.files.size(), "journal file count mismatch");
    else validate_manifest_tail(dir, j);
    if (j.mode == InternalWriteMode::Create)
        require(j.candidate.revision == 1 && j.candidate.files.empty() && j.candidate.manifests.empty() && j.selected.empty(), "invalid create journal");
    else
        require(j.candidate.revision > 1 && !j.selected.empty(), "invalid write journal");
    const auto destinations = j.candidate.version == 2 ? selected_files(dir, j) : j.candidate.files;
    const auto inherited = destinations.size() - j.selected.size();
    require(j.mode == InternalWriteMode::Append || inherited == 0, "non-append inherited data");
    std::set<uint32_t> tasks;
    std::set<std::string> sources;
    for (size_t i = 0; i < j.selected.size(); ++i) {
        const auto &f = j.selected[i];
        const auto &dest = destinations[inherited + i];
        const auto source = fs::path(f.file.path);
        require(tasks.insert(f.identity.task_id).second && sources.insert(f.file.path).second &&
                f.identity.stage_id == j.selected.front().identity.stage_id && source.is_absolute() &&
                source.lexically_normal() == source && f.file.path.find('\0') == std::string::npos &&
                dest.path == (dir / ("data-" + std::to_string(i) + ".parquet")).string() &&
                dest.rows == f.file.rows && same(dest.fingerprint, f.file.fingerprint),
                "journal selected descriptors mismatch");
    }
    return j;
}
CatalogCommit request(const fs::path &dir, const Journal &j) {
    const auto &s = j.candidate;
    const auto metadata = j.round ? "snapshot-retry-" + std::to_string(j.round) + ".txt" : "snapshot.txt";
    return {s.operation, s.table_id, s.name, s.revision - 1, (dir / metadata).string(), s.schema};
}
bool same_request(const CatalogCommit &a, const CatalogCommit &b) {
    return a.request_id == b.request_id && a.table_id == b.table_id && a.name == b.name &&
           a.expected_revision == b.expected_revision && a.metadata_uri == b.metadata_uri && a.schema == b.schema;
}
fs::path round_path(const fs::path &dir, unsigned round) {
    return dir / ("retry-" + std::to_string(round) + ".txt");
}
// Immutable candidate rounds precede the Catalog transition. Read the Catalog
// payload to distinguish a lost transition response from a not-yet-applied round.
Journal active_journal(CatalogClient &catalog, const fs::path &dir, const Journal &original, bool finish_pending = false) {
    const auto stored = catalog.write_request(original.candidate.operation);
    Journal active = original;
    bool found = !stored || same_request(*stored, request(dir, active));
    Journal last = original;
    for (unsigned n = 1; n <= 64 && fs::exists(round_path(dir, n)); ++n) {
        require(original.mode == InternalWriteMode::Append, "non-append has retry journal");
        Journal next = original; next.round = n;
        next.candidate = decode_internal_snapshot(LocalFileIO{}.read_metadata(round_path(dir, n).string()));
        const auto &before = last.candidate;
        require(next.candidate.operation == original.candidate.operation && next.candidate.table_id == before.table_id &&
                next.candidate.name == before.name && next.candidate.schema == before.schema &&
                next.candidate.revision > before.revision && next.candidate.version == before.version &&
                (next.candidate.version == 2 || next.candidate.files.size() >= original.selected.size()),
                "retry candidate identity mismatch");
        if (next.candidate.version == 2) validate_manifest_tail(dir, next);
        else {
            const auto tail = next.candidate.files.size() - original.selected.size();
            const auto old_tail = original.candidate.files.size() - original.selected.size();
            for (size_t i = 0; i < original.selected.size(); ++i) {
                const auto &a = next.candidate.files[tail+i], &b = original.candidate.files[old_tail+i];
                require(a.path == b.path && a.rows == b.rows && same(a.fingerprint, b.fingerprint), "retry changed selected data");
            }
        }
        if (stored && same_request(*stored, request(dir, next))) { active = next; found = true; }
        last = std::move(next);
    }
    require(found, "Catalog candidate missing from durable retry journals");
    // There can be one staged successor: the per-operation lock prevents a new
    // round until the previous Catalog transition has been confirmed.
    if (finish_pending && last.round > active.round &&
        catalog.write_state(original.candidate.operation).value_or(WriteState::Prepared) == WriteState::Prepared) {
        require(last.round == active.round + 1, "retry journal gap");
        const auto &next = last;
        require(catalog.rebase_write(request(dir, active), request(dir, next)) == WriteState::Prepared,
                "retry candidate is terminated");
        active = next;
    }
    return active;
}
Journal refresh_append(CatalogClient &catalog, const fs::path &dir, const Journal &j) {
    if (j.mode != InternalWriteMode::Append || j.round >= 64)
        throw CatalogConflict("internal transaction: strict conflict or append retry budget exhausted");
    const auto latest = catalog.load(j.candidate.name);
    if (latest.table_id != j.candidate.table_id || latest.schema != j.candidate.schema ||
        latest.revision < j.candidate.revision || latest.revision == INT64_MAX)
        throw CatalogConflict("internal transaction: append base identity/schema changed or head did not advance");
    const auto relative = fs::path(latest.metadata_uri).lexically_relative(dir.parent_path());
    require(!relative.empty() && *relative.begin() != "..", "append head outside warehouse");
    Journal next = j; ++next.round;
    next.candidate.parent_metadata = latest.metadata_uri;
    next.candidate.revision = latest.revision + 1;
    if (j.candidate.version == 2) {
        next.candidate.manifests = internal_snapshot_manifests(latest, LocalFileIO{});
        const auto own = new_manifest_refs(dir, j);
        next.candidate.manifests.insert(next.candidate.manifests.end(), own.begin(), own.end());
    } else {
        // Recover immutable v1 journals with their original full-list encoding.
        InternalTableFormat{}.plan(latest, LocalFileIO{});
        auto old = decode_internal_snapshot(LocalFileIO{}.read_metadata(latest.metadata_uri));
        next.candidate.files = internal_snapshot_files(old, LocalFileIO{});
        const auto inherited = j.candidate.files.size() - j.selected.size();
        next.candidate.files.insert(next.candidate.files.end(), j.candidate.files.begin() + inherited, j.candidate.files.end());
    }
    immutable_text(round_path(dir, next.round), encode_internal_snapshot(next.candidate));
    require(catalog.rebase_write(request(dir, j), request(dir, next)) == WriteState::Prepared, "write is terminated");
    return next;
}
void validate_file(const InternalDataFile &f, const Schema &schema, const fs::path &spill) {
    require(same(fingerprint_local_file(f.path), f.fingerprint), "selected file fingerprint changed");
    const auto actual = discover_parquet_table({f.path});
    require(actual.statistics && actual.statistics->rows == f.rows && actual.schema.size() == schema.size(),
            "selected Parquet row count/schema width mismatch");
    std::string predicate;
    for (size_t i = 0; i < schema.size(); ++i) {
        require(actual.schema[i].name == schema[i].name && actual.schema[i].type == schema[i].type,
                "selected Parquet column name/type mismatch");
        if (!schema[i].nullable) {
            if (!predicate.empty()) predicate += " OR ";
            predicate += sql_identifier(schema[i].name) + " IS NULL";
        }
    }
    if (!predicate.empty()) {
        DuckDBExecutor executor(spill.string());
        bool invalid = false;
        executor.query("SELECT 1 FROM read_parquet(" + sql_string(f.path) + ") WHERE " + predicate + " LIMIT 1",
                       [&](duckdb_data_chunk c) { invalid |= duckdb_data_chunk_get_size(c) != 0; return true; });
        require(!invalid, "NULL in required internal column");
    }
    require(same(fingerprint_local_file(f.path), f.fingerprint), "file changed during validation");
}
void seal_locked(CatalogClient &catalog, const fs::path &dir, const Journal &j) {
    const auto r = request(dir, j);
    const auto state = catalog.begin_write(r);
    if (state == WriteState::Committed) return;
    require(state == WriteState::Prepared, "write is aborted");
    const auto destinations = j.candidate.version == 2 ? selected_files(dir, j) : j.candidate.files;
    const auto inherited = destinations.size() - j.selected.size();
    for (size_t i = 0; i < j.selected.size(); ++i) {
        const auto &dest = destinations.at(inherited + i);
        catalog.reserve_files(r.request_id, {dest.path});
        if (!fs::exists(dest.path)) {
            validate_file(j.selected[i].file, j.candidate.schema, dir / "spill");
            publish_local_file(j.selected[i].file.path, dest.path);
        }
        validate_file(dest, j.candidate.schema, dir / "spill");
        sync_directory(dir);
        catalog.record_published_file(r.request_id, {dest.path, static_cast<int64_t>(dest.fingerprint.bytes),
                                                    dest.fingerprint.sha256});
    }
    if (j.candidate.version == 2) {
        validate_manifest_tail(dir, j);
        const auto manifests = new_manifests(dir, j); const auto own = new_manifest_refs(dir, j);
        for (size_t i = 0; i < manifests.size(); ++i) {
            const auto &ref = own[i]; catalog.reserve_files(r.request_id, {ref.path});
            immutable_text(ref.path, encode_internal_manifest(manifests[i]));
            require(same(fingerprint_local_file(ref.path), ref.fingerprint), "published manifest changed");
            catalog.record_published_file(r.request_id, {ref.path, static_cast<int64_t>(ref.fingerprint.bytes), ref.fingerprint.sha256});
        }
    }
    catalog.reserve_files(r.request_id, {r.metadata_uri});
    immutable_text(r.metadata_uri, encode_internal_snapshot(j.candidate));
    const auto digest = fingerprint_local_file(r.metadata_uri);
    catalog.record_published_file(r.request_id, {r.metadata_uri, static_cast<int64_t>(digest.bytes), digest.sha256});
    std::vector<std::string> roots{r.metadata_uri};
    if (!j.candidate.parent_metadata.empty()) roots.push_back(j.candidate.parent_metadata);
    if (j.candidate.version == 1) {
        for (const auto &f : j.candidate.files) roots.push_back(f.path);
        std::sort(roots.begin(), roots.end()); roots.erase(std::unique(roots.begin(), roots.end()), roots.end());
        catalog.seal_references(r.request_id, roots);
        return;
    }
    std::vector<PublishedFile> groups;
    std::vector<size_t> missing;
    const auto own = new_manifest_refs(dir, j);
    const auto inherited_manifests = j.candidate.manifests.size() - own.size();
    bool bootstrap = false;
    for (size_t i = 0; i < j.candidate.manifests.size(); ++i) {
        const auto &m = j.candidate.manifests[i];
        groups.push_back({m.path, static_cast<int64_t>(m.fingerprint.bytes), m.fingerprint.sha256});
        if (!catalog.reference_group_registered(j.candidate.table_id, groups.back())) {
            missing.push_back(i); bootstrap |= i < inherited_manifests;
        }
    }
    // One-time import of pre-index manifests validates their complete union.
    // Once registered, ordinary append/rebase only handles manifest descriptors.
    if (bootstrap) internal_snapshot_files(j.candidate, LocalFileIO{});
    for (const auto i : missing) {
        auto single = j.candidate; single.manifests = {j.candidate.manifests[i]};
        std::vector<std::string> leaves;
        for (const auto &f : internal_snapshot_files(single, LocalFileIO{})) leaves.push_back(f.path);
        catalog.register_reference_group(r.request_id, groups[i], leaves);
    }
    catalog.seal_reference_groups(r.request_id, roots, groups);
}
}
InternalTransaction::InternalTransaction(CatalogClient &catalog, fs::path warehouse) : catalog_(catalog) {
    warehouse = fs::absolute(warehouse).lexically_normal();
    fs::create_directories(warehouse);
    warehouse_ = fs::canonical(warehouse);
    // Sync newly created ancestors too, before publishing any operation.
    for (auto p = warehouse_; p != p.root_path(); p = p.parent_path()) sync_directory(p);
    directory(warehouse_ / "operations");
}
void InternalTransaction::prepare(const InternalWrite &w) { prepare_impl(w, false); }
void InternalTransaction::prepare_impl(const InternalWrite &w, bool abandon_failure) {
    identifier(w.operation); identifier(w.query); validate_schema(w.base.schema);
    require(w.mode == InternalWriteMode::Create || w.mode == InternalWriteMode::Append ||
            w.mode == InternalWriteMode::Overwrite, "invalid write mode");
    require(w.base.revision >= 0 && w.base.revision < INT64_MAX, "invalid base revision");
    const auto dir = operation_path(warehouse_, w.operation);
    directory(dir);
    Lock lock(dir);
    Journal j{w.mode, w.query, {w.base.table_id, w.base.name, w.operation, w.base.metadata_uri,
                             w.base.revision + 1, w.base.schema, {}, 1, {}}, w.selected};
    j.candidate.version = fs::exists(dir / "operation.txt") ? load(dir).candidate.version : 2;
    if (w.mode == InternalWriteMode::Create) {
        require(w.base.revision == 0 && w.base.metadata_uri.empty() && w.selected.empty(), "invalid create request");
    } else {
        require(w.base.revision > 0 && !w.selected.empty(), "write requires a base snapshot and terminal output");
        const auto base = catalog_.load(w.base.name, w.base.revision);
        require(base.table_id == w.base.table_id && base.metadata_uri == w.base.metadata_uri &&
                base.schema == w.base.schema, "base snapshot mismatch");
        const auto relative = fs::path(base.metadata_uri).lexically_relative(warehouse_ / "operations");
        require(!relative.empty() && *relative.begin() != "..", "base is outside internal warehouse");
        if (j.candidate.version == 1) {
            InternalTableFormat{}.plan(base, LocalFileIO{});
            const auto old = decode_internal_snapshot(LocalFileIO{}.read_metadata(base.metadata_uri));
            if (w.mode == InternalWriteMode::Append) j.candidate.files = internal_snapshot_files(old, LocalFileIO{});
        } else if (w.mode == InternalWriteMode::Append)
            j.candidate.manifests = internal_snapshot_manifests(base, LocalFileIO{});
    }
    std::set<uint32_t> tasks;
    std::set<std::string> paths;
    require(w.selected.size() <= 10000, "too many selected files");
    for (size_t i = 0; i < w.selected.size(); ++i) {
        const auto &f = w.selected[i];
        const auto p = fs::path(f.file.path);
        require(f.identity.query_id == w.query && f.identity.stage_id == w.selected.front().identity.stage_id &&
                tasks.insert(f.identity.task_id).second && paths.insert(f.file.path).second && p.is_absolute() &&
                p.lexically_normal() == p && f.file.path.find('\0') == std::string::npos,
                "mixed or duplicate selected Task/Attempt/source");
        auto dest = f.file;
        dest.path = (dir / ("data-" + std::to_string(i) + ".parquet")).string();
        if (j.candidate.version == 1) j.candidate.files.push_back(std::move(dest));
    }
    if (j.candidate.version == 2) {
        const auto own = new_manifest_refs(dir, j);
        j.candidate.manifests.insert(j.candidate.manifests.end(), own.begin(), own.end());
    }
    immutable_text(dir / "operation.txt", encode(j));
    try {
        const auto active = active_journal(catalog_, dir, j, true);
        try {
            require(catalog_.begin_write(request(dir, active)) != WriteState::Aborted, "write is aborted");
        } catch (const CatalogRevisionConflict &) {
            if (w.mode != InternalWriteMode::Append) throw;
            refresh_append(catalog_, dir, active);
        }
    } catch (...) {
        if (abandon_failure) {
            try { immutable_text(dir / "abandon.txt", "CSPARK_ABANDON 1\n"); }
            catch (...) { log_stderr("master", "transaction", "WARN", "abandon_request_unconfirmed", w.operation); }
        }
        throw;
    }
}
void InternalTransaction::prepare_for_commit(const InternalWrite &w) {
    prepare_impl(w, true); // Identity/validation failures before journal matching must not abandon another request.
    try { seal(w.operation); }
    catch (...) {
        try {
            const auto dir = operation_path(warehouse_, w.operation);
            Lock lock(dir);
            immutable_text(dir / "abandon.txt", "CSPARK_ABANDON 1\n");
        } catch (...) { log_stderr("master", "transaction", "WARN", "abandon_request_unconfirmed", w.operation); }
        throw;
    }
}

void InternalTransaction::seal(const std::string &operation) {
    const auto dir = operation_path(warehouse_, operation);
    Lock lock(dir); auto j = active_journal(catalog_, dir, load(dir), true);
    for (unsigned attempt = 0;; ++attempt) {
        try { seal_locked(catalog_, dir, j); return; }
        catch (const CatalogRevisionConflict &) {
            if (j.mode != InternalWriteMode::Append || attempt >= 8) throw;
            j = refresh_append(catalog_, dir, j);
        }
    }
}
CatalogSnapshot InternalTransaction::commit(const std::string &operation) {
    const auto dir = operation_path(warehouse_, operation);
    Lock lock(dir); auto j = active_journal(catalog_, dir, load(dir), true);
    for (unsigned attempt = 0;; ++attempt) {
        // Transport errors propagate as unknown. Only a definite conflict can
        // trigger refresh, and a durable receipt always wins over current head.
        if (const auto receipt = catalog_.committed(operation)) {
            require(same_request(request(dir, j), {operation, receipt->table_id, receipt->name,
                    receipt->revision - 1, receipt->metadata_uri, receipt->schema}), "receipt candidate mismatch");
            return *receipt;
        }
        try {
            seal_locked(catalog_, dir, j);
            return catalog_.commit(request(dir, j));
        } catch (const CatalogRevisionConflict &) {
            if (j.mode != InternalWriteMode::Append || attempt >= 8) throw;
            // Reconfirm before changing any candidate, including on replay.
            if (catalog_.committed(operation)) return catalog_.commit(request(dir, j));
            if (catalog_.write_state(operation) == WriteState::Aborted) throw;
            std::this_thread::sleep_for(std::chrono::milliseconds(10u << std::min(attempt, 5u)));
            j = refresh_append(catalog_, dir, j);
        }
    }
}
std::optional<WriteState> InternalTransaction::status(const std::string &operation) {
    const auto dir = operation_path(warehouse_, operation);
    Lock lock(dir); const auto j = active_journal(catalog_, dir, load(dir));
    const auto state = catalog_.write_state(operation);
    if (state) require(catalog_.begin_write(request(dir, j)) == *state, "operation state changed");
    return state;
}
void InternalTransaction::abort(const std::string &operation) {
    const auto dir = operation_path(warehouse_, operation);
    Lock lock(dir); const auto j = active_journal(catalog_, dir, load(dir));
    require(catalog_.abort_write(request(dir, j)) == WriteState::Aborted, "committed write cannot be aborted");
}
uint64_t InternalTransaction::reclaim(const std::string &operation) {
    const auto dir = operation_path(warehouse_, operation);
    Lock lock(dir); const auto j = active_journal(catalog_, dir, load(dir));
    require(catalog_.begin_write(request(dir, j)) == WriteState::Aborted, "reclaim requires confirmed abort");
    const auto files = catalog_.fence_orphan_files(operation);
    uint64_t removed = 0;
    for (const auto &file : files) {
        const auto p = fs::path(file.uri);
        require(p.parent_path() == dir && (p.filename() == "snapshot.txt" ||
                (p.filename().string().rfind("manifest-", 0) == 0 && p.extension() == ".txt") ||
                (p.filename().string().rfind("snapshot-retry-", 0) == 0 && p.extension() == ".txt") ||
                (p.filename().string().rfind("data-", 0) == 0 && p.extension() == ".parquet")),
                "object outside operation ownership");
        if (!fs::exists(p)) continue;
        require(same(fingerprint_local_file(p), {static_cast<uint64_t>(file.bytes), file.sha256}),
                "reclaim fingerprint mismatch");
        if (fs::remove(p)) ++removed;
    }
    sync_directory(dir);
    return removed;
}
struct InternalTransactionCleanup::Impl {
    Endpoint endpoint;
    fs::path warehouse;
    std::mutex mutex;
    std::condition_variable changed;
    bool stopping = false, notified = true;
    std::thread thread;
    CatalogClient client;
    InternalTransaction tx;
    Impl(Endpoint endpoint_p, fs::path warehouse_p)
        : endpoint(std::move(endpoint_p)), client(endpoint, 3000), tx(client, warehouse_p) {
        warehouse = fs::canonical(warehouse_p);
    }
    void sweep() {
        for (const auto &entry : fs::directory_iterator(warehouse / "operations")) {
            { std::lock_guard<std::mutex> lock(mutex); if (stopping) return; }
            if (entry.is_symlink() || !entry.is_directory()) continue;
            const auto marker = entry.path() / "abandon.txt";
            if (!fs::exists(marker)) continue;
            try {
                fingerprint_local_file(marker);
                require(LocalFileIO{}.read_metadata(marker.string()) == "CSPARK_ABANDON 1\n", "invalid abandonment request");
                const auto operation = entry.path().filename().string();
                // Catalog remains the authority. A concurrent commit/unknown reply
                // cannot become permission to reclaim a committed operation.
                if (tx.status(operation) != WriteState::Committed) {
                    tx.abort(operation);
                    tx.reclaim(operation);
                }
                fs::remove(marker);
                sync_directory(entry.path());
            } catch (const std::exception &error) {
                log_stderr("master", "transaction", "WARN", "abandon_cleanup_unconfirmed", error.what());
            }
        }
    }
    void run() {
        std::unique_lock<std::mutex> lock(mutex);
        while (!stopping) {
            changed.wait_for(lock, std::chrono::seconds(1), [&] { return stopping || notified; });
            if (stopping) break;
            notified = false;
            lock.unlock();
            try { sweep(); }
            catch (const std::exception &error) { log_stderr("master", "transaction", "WARN", "abandon_scan_unconfirmed", error.what()); }
            lock.lock();
        }
    }
};
InternalTransactionCleanup::InternalTransactionCleanup(Endpoint endpoint, fs::path warehouse)
    : impl_(std::make_unique<Impl>(std::move(endpoint), std::move(warehouse))) {
    impl_->thread = std::thread([this] { impl_->run(); });
}
InternalTransactionCleanup::~InternalTransactionCleanup() {
    { std::lock_guard<std::mutex> lock(impl_->mutex); impl_->stopping = true; }
    impl_->changed.notify_all();
    if (impl_->thread.joinable()) impl_->thread.join();
}
void InternalTransactionCleanup::wake() {
    { std::lock_guard<std::mutex> lock(impl_->mutex); impl_->notified = true; }
    impl_->changed.notify_all();
}
} // namespace cspark
