#pragma once
#include "cspark/common/schema.hpp"
#include "cspark/transport/client.hpp"
#include <iosfwd>
#include <stdexcept>
namespace cspark {
enum class MetadataErrorCode { Validation = 1, Conflict = 2, NotFound = 3, IO = 4, Unknown = 5 };
class MetadataError : public std::runtime_error {
  public:
    MetadataErrorCode code;
    MetadataError(MetadataErrorCode value, const std::string &message)
        : std::runtime_error(message), code(value) {}
};
struct MetadataTable {
    std::string catalog = "local", ns = "default", name;
};
struct MetadataRead {
    MetadataTable table;
    std::string read_id, table_id, metadata;
    int64_t snapshot = 0, revision = 0;
    int32_t schema_id = 0;
    Schema schema;
    std::vector<std::string> files;
};
struct MetadataFile {
    std::string query;
    uint32_t stage = 0, task = 0, attempt = 0;
    std::string path;
    uint64_t rows = 0, bytes = 0;
    std::string sha256;
};
struct MetadataWrite {
    MetadataTable table;
    std::string operation, query, table_id, base_metadata;
    bool overwrite = false;
    int32_t schema_id = 0;
    Schema schema;
};
void metadata_schema(std::ostream &, const Schema &);
Schema metadata_schema(std::istream &);
void metadata_table(std::ostream &, const MetadataTable &);
MetadataTable metadata_table(std::istream &);
void metadata_write(std::ostream &, const MetadataWrite &);
MetadataWrite metadata_write(std::istream &);
void metadata_files(std::ostream &, const std::vector<MetadataFile> &);
std::vector<MetadataFile> metadata_files(std::istream &);
void metadata_read(std::ostream &, const MetadataRead &);
MetadataRead metadata_read(std::istream &);
// Trusted cluster protocol v1; each mutating call has an immutable operation ID.
class MetadataClient {
  public:
    explicit MetadataClient(Endpoint endpoint) : client_(std::move(endpoint), 300000) {}
    std::string call(const std::string &body);
    MetadataRead create(const MetadataTable &, const std::string &operation, const Schema &);
    MetadataRead acquire(const MetadataTable &, const std::string &read_id, int64_t revision = 0);
    void release(const MetadataTable &, const std::string &read_id);
    void begin(const MetadataWrite &);
    void seal(const MetadataWrite &, const std::vector<MetadataFile> &);
    MetadataRead commit(const MetadataWrite &);
    std::string status(const MetadataWrite &);
    void abort(const MetadataWrite &);
    void reclaim(const MetadataWrite &);

  private:
    RpcClient client_;
};
} // namespace cspark
