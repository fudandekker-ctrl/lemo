#include "lemo/catalog/catalog_client.hpp"
#include "file_publication_operations.hpp"
namespace lemo {
namespace {
struct NativeS3 {
    S3FileReceipt publish(const std::filesystem::path &source, const std::string &uri,
                          const std::atomic<bool> *stop, const std::string &token) {
        return publish_s3_file(source, uri, stop, token);
    }
    bool verify(const std::string &uri, const FileFingerprint &expected, const std::string &token) {
        return verify_s3_receipt(uri, expected, token);
    }
    S3Removal remove(const std::string &uri, const FileFingerprint &expected) {
        return remove_s3_receipt(uri, expected);
    }
};
}
PublishedFile publish_reserved_s3_file(CatalogClient &catalog, const std::string &id,
    const std::filesystem::path &source, const std::string &uri, const FileFingerprint &expected,
    const std::atomic<bool> *stop, const std::filesystem::path &receipt) {
    NativeS3 s3;
    return file_publication_detail::publish_reserved_s3_file(catalog, s3, id, source, uri, expected, stop, receipt);
}
PublishedFile reconcile_reserved_s3_file(CatalogClient &catalog, const std::string &id,
    const std::filesystem::path &source, const std::string &uri, const std::filesystem::path &receipt) {
    NativeS3 s3;
    return file_publication_detail::reconcile_reserved_s3_file(catalog, s3, id, source, uri, receipt);
}
LocalReclaimResult reclaim_s3_request(CatalogClient &catalog, const std::string &id) {
    NativeS3 s3;
    return file_publication_detail::reclaim_s3_request(catalog, s3, id);
}
} // namespace lemo
