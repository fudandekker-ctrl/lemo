#pragma once
#include "lemo/catalog/internal_metadata.hpp"
#include "lemo/protocol/task.hpp"
#include <memory>
#include <optional>

namespace lemo {
class CatalogClient;
struct Endpoint;
enum class InternalWriteMode { Create, Append, Overwrite };
struct InternalSelectedFile {
    TaskIdentity identity;
    InternalDataFile file;
};
struct InternalWrite {
    std::string operation, query;
    InternalWriteMode mode = InternalWriteMode::Append;
    // Create: revision=0, empty metadata URI, caller supplies stable identity and schema.
    // Others: exact fixed internal snapshot, obtained from Catalog.
    CatalogSnapshot base;
    std::vector<InternalSelectedFile> selected;
};
// Local durable warehouse, trusted cooperating clients, one Catalog authority.
// Immutable operation journals bind complete requests. No dependency on iceberg-cpp.
class InternalTransaction {
public:
    InternalTransaction(CatalogClient &, std::filesystem::path warehouse);
    void prepare(const InternalWrite &);
    // Publication entry: failed prepare/seal requests durable abandonment; never wraps commit.
    void prepare_for_commit(const InternalWrite &);
    void seal(const std::string &operation);
    CatalogSnapshot commit(const std::string &operation);
    std::optional<WriteState> status(const std::string &operation);
    void abort(const std::string &operation);
    uint64_t reclaim(const std::string &operation);
private:
    void prepare_impl(const InternalWrite &, bool abandon_failure);
    CatalogClient &catalog_;
    std::filesystem::path warehouse_;
};
// One host per warehouse; only explicit durable abandonment requests are scanned.
class InternalTransactionCleanup {
public:
    InternalTransactionCleanup(Endpoint, std::filesystem::path warehouse);
    ~InternalTransactionCleanup();
    void wake();
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace lemo
