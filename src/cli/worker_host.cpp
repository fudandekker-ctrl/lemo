#include "worker_host.hpp"
#include "cspark/catalog/catalog_service.hpp"
#include "cspark/cli/open_table_execution.hpp"
#include "cspark/storage/s3_write.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "cspark/transaction/file_publication.hpp"
#include "cspark/transaction/append.hpp"
#include <stdexcept>
namespace fs = std::filesystem;
std::unique_ptr<cspark::WorkerServer> make_registered_worker(cspark::Endpoint bind, std::string advertise, fs::path root) {
    return std::make_unique<cspark::WorkerServer>(std::move(bind), std::move(advertise), std::move(root),
                [](const fs::path &source, const cspark::RemoteTableWrite &target, const std::atomic<bool> *stop) {
                    cspark::CatalogClient catalog(target.catalog);
                    cspark::publish_reserved_s3_file(catalog, target.request_id, source, target.uri,
                        cspark::fingerprint_local_file(source), stop, source.parent_path() / "uploaded.receipt");
                }, [](const fs::path &source, const cspark::RemoteTableWrite &target) {
                    cspark::CatalogClient catalog(target.catalog);
                    const auto state = catalog.write_state(target.request_id);
                    if (state != cspark::WriteState::Committed && state != cspark::WriteState::Aborted)
                        throw std::runtime_error("publication release requires terminated write");
                    const auto expected = cspark::fingerprint_local_file(source);
                    bool confirmed = false;
                    for (const auto &receipt : catalog.published_files(target.request_id))
                        if (receipt.uri == target.uri) confirmed = receipt.bytes >= 0 &&
                            static_cast<uint64_t>(receipt.bytes) == expected.bytes && receipt.sha256 == expected.sha256;
                    if (!confirmed) throw std::runtime_error("publication release requires matching durable receipt");
                    if (state == cspark::WriteState::Committed) {
                        if (!cspark::verify_s3_receipt(target.uri, expected))
                            throw std::runtime_error("publication release requires matching remote receipt");
                    } else {
                        bool fenced = false;
                        for (const auto &file : catalog.fence_orphan_files(target.request_id))
                            if (file.uri == target.uri && file.bytes >= 0 && static_cast<uint64_t>(file.bytes) == expected.bytes &&
                                file.sha256 == expected.sha256) fenced = true;
                        if (!fenced || !cspark::s3_object_absent(target.uri))
                            throw std::runtime_error("aborted publication release requires fenced absent object");
                    }
                }, [](const fs::path &source, const cspark::RemoteTableWrite &target) {
                    cspark::CatalogClient catalog(target.catalog);
                    cspark::reconcile_reserved_s3_file(catalog, target.request_id, source, target.uri,
                        source.parent_path() / "uploaded.receipt");
                }, cspark::write_native_table);
}
