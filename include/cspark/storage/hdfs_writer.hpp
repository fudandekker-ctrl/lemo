#pragma once
#include <cstdint>
#include <memory>
#include <string>

namespace cspark {
bool native_hdfs_writer_available();
// Encoded-byte adapter over the pinned HDFS extension bridge. This layer owns
// no Query/Attempt selection, result lease, quota or deletion policy.
class NativeHdfsWriter {
public:
    NativeHdfsWriter(const std::string &url,const std::string &config,const std::string &user,const std::string &path);
    ~NativeHdfsWriter();
    NativeHdfsWriter(const NativeHdfsWriter &)=delete;
    NativeHdfsWriter &operator=(const NativeHdfsWriter &)=delete;
    void ready();
    uint64_t file_id() const;
    void append(const void *,uint64_t);
    void close();
    void request_stop();
    bool drained() const;
    bool owns_file() const;
    bool creation_uncertain() const;
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
void read_hdfs_output(const std::string &uri,uint64_t size,uint64_t offset,void *,uint64_t bytes);
}
