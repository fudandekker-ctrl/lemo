#include "cspark/storage/hdfs_writer.hpp"
#include "hdfs_read_backend.hpp"
#include <stdexcept>
#ifdef CSPARK_WITH_HDFS_WRITER
extern "C" {
struct CsparkWriter;
CsparkWriter *cspark_hdfs_new(const char *,const char *,const char *,const char *);
int cspark_hdfs_ready(CsparkWriter *);
int cspark_hdfs_write(CsparkWriter *,const unsigned char *,size_t);
int cspark_hdfs_close(CsparkWriter *);
void cspark_hdfs_cancel(CsparkWriter *);
const char *cspark_hdfs_error(const CsparkWriter *);
bool cspark_hdfs_drained(const CsparkWriter *);
uint64_t cspark_hdfs_file_id(const CsparkWriter *);
bool cspark_hdfs_owned(const CsparkWriter *);
bool cspark_hdfs_uncertain(const CsparkWriter *);
void cspark_hdfs_free(CsparkWriter *);
}
#endif
namespace cspark {
bool native_hdfs_writer_available() {
#ifdef CSPARK_WITH_HDFS_WRITER
    return true;
#else
    return false;
#endif
}
struct NativeHdfsWriter::Impl {
#ifdef CSPARK_WITH_HDFS_WRITER
    CsparkWriter *writer=nullptr;
    void require(int result) {if(result)throw std::runtime_error(cspark_hdfs_error(writer));}
    ~Impl() {if(writer){cspark_hdfs_cancel(writer);cspark_hdfs_free(writer);}}
#endif
};
NativeHdfsWriter::NativeHdfsWriter(const std::string &url,const std::string &config,const std::string &user,const std::string &path)
    : impl_(std::make_unique<Impl>()) {
#ifdef CSPARK_WITH_HDFS_WRITER
    impl_->writer=cspark_hdfs_new(url.c_str(),config.c_str(),user.c_str(),path.c_str());
    if(!impl_->writer)throw std::runtime_error("cannot create native HDFS writer");
#else
    (void)url;(void)config;(void)user;(void)path;
    throw std::runtime_error("native HDFS result writer is not built");
#endif
}
NativeHdfsWriter::~NativeHdfsWriter()=default;
void NativeHdfsWriter::ready() {
#ifdef CSPARK_WITH_HDFS_WRITER
    impl_->require(cspark_hdfs_ready(impl_->writer));
#endif
}
uint64_t NativeHdfsWriter::file_id() const {
#ifdef CSPARK_WITH_HDFS_WRITER
    return cspark_hdfs_file_id(impl_->writer);
#else
    return 0;
#endif
}
void NativeHdfsWriter::append(const void *data,uint64_t bytes) {
    if(!bytes)return;
    if(!data)throw std::invalid_argument("native HDFS write has no source buffer");
#ifdef CSPARK_WITH_HDFS_WRITER
    impl_->require(cspark_hdfs_write(impl_->writer,static_cast<const unsigned char *>(data),static_cast<size_t>(bytes)));
#else
    (void)data;(void)bytes;
#endif
}
void NativeHdfsWriter::close() {
#ifdef CSPARK_WITH_HDFS_WRITER
    impl_->require(cspark_hdfs_close(impl_->writer));
#endif
}
void NativeHdfsWriter::request_stop() {
#ifdef CSPARK_WITH_HDFS_WRITER
    cspark_hdfs_cancel(impl_->writer);
#endif
}
bool NativeHdfsWriter::drained() const {
#ifdef CSPARK_WITH_HDFS_WRITER
    return cspark_hdfs_drained(impl_->writer);
#else
    return true;
#endif
}
bool NativeHdfsWriter::owns_file() const {
#ifdef CSPARK_WITH_HDFS_WRITER
    return cspark_hdfs_owned(impl_->writer);
#else
    return false;
#endif
}
bool NativeHdfsWriter::creation_uncertain() const {
#ifdef CSPARK_WITH_HDFS_WRITER
    return cspark_hdfs_uncertain(impl_->writer);
#else
    return false;
#endif
}
void read_hdfs_output(const std::string &uri,uint64_t size,uint64_t offset,void *data,uint64_t bytes) {
    auto reader=configured_hdfs_backend();
    if(reader->stat(uri).bytes!=size)throw std::runtime_error("HDFS candidate size changed");
    reader->read_range(uri,offset,data,bytes);
}
}
