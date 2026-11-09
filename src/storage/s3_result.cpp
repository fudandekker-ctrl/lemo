#include "cspark/storage/s3_result.hpp"
#include "cspark/storage/storage.hpp"
#include <duckdb.hpp>
#include <duckdb/common/file_system.hpp>
#include <duckdb/common/opener_file_system.hpp>
#include <duckdb/common/error_data.hpp>
#include <duckdb/main/client_context_file_opener.hpp>
#include <duckdb/main/http/http_transport_manager.hpp>
#include <array>

namespace cspark {
namespace {
// Publication policy belongs to this handle only. In particular, never SET
// extra_http_headers: that setting is GLOBAL in the pinned httpfs version.
class PublicationFileSystem final : public duckdb::OpenerFileSystem {
    duckdb::FileSystem &filesystem_;
    duckdb::FileOpener &opener_;
public:
    PublicationFileSystem(duckdb::FileSystem &filesystem, duckdb::FileOpener &opener)
        : filesystem_(filesystem), opener_(opener) {}
    duckdb::FileSystem &GetFileSystem() const override { return filesystem_; }
    duckdb::optional_ptr<duckdb::FileOpener> GetOpener() const override { return &opener_; }
};
class PublicationOpener final : public duckdb::ClientContextFileOpener {
    duckdb::Value headers_;
public:
    PublicationOpener(duckdb::ClientContext &context, const std::string &token)
        : ClientContextFileOpener(context), headers_(duckdb::Value::MAP(duckdb::LogicalType::VARCHAR,
            duckdb::LogicalType::VARCHAR, {duckdb::Value("If-None-Match"), duckdb::Value("x-amz-meta-cspark-publication")},
            {duckdb::Value("*"), duckdb::Value(token)})) {}
    duckdb::SettingLookupResult TryGetCurrentSetting(const duckdb::Identifier &key, duckdb::Value &result) override {
        if (key == "extra_http_headers") result = headers_;
        else if (key == "http_retries") result = duckdb::Value::UBIGINT(0);
        else return ClientContextFileOpener::TryGetCurrentSetting(key, result);
        return duckdb::SettingLookupResult(duckdb::SettingScope::LOCAL);
    }
    duckdb::SettingLookupResult TryGetCurrentSetting(const duckdb::Identifier &key, duckdb::Value &result,
                                                     duckdb::FileOpenerInfo &) override {
        return TryGetCurrentSetting(key, result);
    }
};
}
// The only engine-private access is opening file handles on an ordinary
// connection. No SQL table materialization or second Parquet encoder is used.
class S3ResultWriter {
public:
    static void upload(DuckDBExecutor &executor, const std::filesystem::path &source, const std::string &uri,
                       const FileFingerprint &expected, const std::atomic<bool> &stop, bool &dispatched) {
        duckdb_connection upload_connection = nullptr;
        if (duckdb_connect(executor.instance_->database_, &upload_connection) == DuckDBError)
            throw std::runtime_error("cannot open result publication connection");
        struct Disconnect {
            duckdb_connection &connection;
            ~Disconnect() { duckdb_disconnect(&connection); }
        } disconnect{upload_connection};
        auto &connection = *reinterpret_cast<duckdb::Connection *>(upload_connection);
        connection.BeginTransaction();
        auto &context = *connection.context;
        auto cancelled = std::shared_ptr<std::atomic<bool>>(const_cast<std::atomic<bool> *>(&stop), [](std::atomic<bool> *) {});
        duckdb::HTTPTransportManager::SetInterruptFlag(context, cancelled);
        const auto check = [&] { executor.check_stopped(); if (stop.load()) throw Cancelled(); };
        PublicationOpener opener(context, fingerprint_bytes(uri).sha256);
        auto &database_files = duckdb::FileSystem::GetFileSystem(*opener.TryGetDatabase()).Cast<duckdb::OpenerFileSystem>();
        auto &filesystem = database_files.GetFileSystem();
        PublicationFileSystem files(filesystem, opener);
        auto input = files.OpenFile(source.string(), duckdb::FileFlags::FILE_FLAGS_READ);
        if (input->GetFileSize() != expected.bytes) throw std::runtime_error("result source length changed");
        check();
        // Conservative before the first write: failures after this boundary keep
        // ResultStore's unknown-publication ownership until reconciliation.
        auto output = files.OpenFile(uri, duckdb::FileFlags::FILE_FLAGS_WRITE |
            duckdb::FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
        dispatched = true;
        try {
            std::array<char, 65536> buffer;
            for (uint64_t offset = 0; offset < expected.bytes;) {
                check();
                const auto count = std::min<uint64_t>(buffer.size(), expected.bytes - offset);
                input->Read(buffer.data(), count, offset);
                filesystem.Write(*output, buffer.data(), count, offset);
                offset += count;
            }
            check();
            filesystem.FileSync(*output);
            check();
            output->Close();
            connection.Commit();
        } catch (...) {
            // DuckDB owns in-flight part drain and multipart abort. Never let a
            // destructor finalize a partial file, nor replace the primary error.
            try { output->AbortWrite(); } catch (...) {}
            throw;
        }
    }
};
S3FileReceipt publish_s3_result(DuckDBExecutor &executor, const std::filesystem::path &source,
    const std::string &uri, const FileFingerprint &expected, const std::atomic<bool> &stop, bool &dispatched) {
    dispatched = false;
    validate_s3_uri(uri);
    const auto check = [&] { if (stop.load()) throw Cancelled(); };
    check();
    if (expected.bytes > 5ULL * 1024 * 1024 * 1024) throw std::invalid_argument("result upload exceeds 5 GiB");
    const auto before = fingerprint_local_file(source, check);
    if (before.bytes != expected.bytes || before.sha256 != expected.sha256)
        throw std::runtime_error("result source fingerprint changed");
    configure_s3(executor);
    check();
    try { S3ResultWriter::upload(executor, source, uri, expected, stop, dispatched); }
    catch (const std::exception &error) {
        if (!dispatched) throw;
        const duckdb::ErrorData details(error);
        const auto status = details.ExtraInfo().find("status_code");
        // Pinned httpfs ThrowFailure preserves the primary HTTP 412 even when
        // multipart abort fails, appending the secondary failure to RawMessage.
        // Such a failure is not a clean conflict: retain unknown ownership.
        const bool secondary_failure = details.RawMessage().find("\n\nAdditionally, ") != std::string::npos;
        if (!stop.load() && !secondary_failure && status != details.ExtraInfo().end() && status->second == "412") {
            dispatched = false;
            throw S3ObjectExists("S3 publication: destination exists");
        }
        throw PublicationUncertain("S3 publication outcome uncertain; inspect reserved object");
    }
    try {
        const auto after = fingerprint_local_file(source, check);
        if (after.bytes != expected.bytes || after.sha256 != expected.sha256) throw std::runtime_error("source changed");
        check();
    } catch (...) { throw PublicationUncertain("S3 publication verification failed; inspect reserved object"); }
    return {uri, expected.bytes, expected.sha256};
}
}
