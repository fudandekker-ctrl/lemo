#pragma once
#include "lemo/common/cancelled.hpp"
#include "lemo/transaction/file_publication.hpp"
#include "lemo/storage/s3_write.hpp"
#include "lemo/storage/uri.hpp"
#include <algorithm>
#include <limits>
#include <fstream>
#include <iomanip>
#include <sstream>
#include <random>
namespace lemo::file_publication_detail {
inline std::string receipt_text(const std::string &request, const std::string &uri, const FileFingerprint &file) {
    std::ostringstream out;
    out << "LEMO_S3_PUBLICATION 1\n" << std::quoted(request) << '\n' << std::quoted(uri) << '\n'
        << file.bytes << ' ' << std::quoted(file.sha256) << '\n';
    return out.str();
}
template<class Catalog, class S3>
PublishedFile publish_reserved_s3_file(Catalog &catalog, S3 &s3, const std::string &request_id,
    const std::filesystem::path &source, const std::string &uri, const FileFingerprint &expected,
    const std::atomic<bool> *stop, const std::filesystem::path &durable_receipt) {
    if (stop && stop->load()) throw Cancelled();
    validate_s3_uri(uri);
    if (expected.bytes > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
        expected.sha256.size() != 64 || expected.sha256.find_first_not_of("0123456789abcdef") != std::string::npos)
        throw std::invalid_argument("invalid selected publication fingerprint");
    if (catalog.write_state(request_id) != WriteState::Prepared)
        throw CatalogConflict("publication requires prepared write");
    const auto owned = catalog.owned_files(request_id);
    if (std::find(owned.begin(), owned.end(), uri) == owned.end())
        throw CatalogConflict("publication requires owned reservation");
    for (const auto &file : catalog.published_files(request_id)) if (file.uri == uri)
        throw CatalogConflict("publication already acknowledged; use recovery");
    const auto actual = fingerprint_local_file(source);
    if (actual.bytes != expected.bytes || actual.sha256 != expected.sha256)
        throw std::runtime_error("selected publication source changed");
    const auto staged = std::filesystem::path(durable_receipt.string() + ".tmp");
    if (!durable_receipt.empty() && (std::filesystem::exists(durable_receipt) || std::filesystem::exists(staged)))
        throw std::runtime_error("publication receipt already exists; reconcile instead");
    std::string publication_token;
    if (!durable_receipt.empty()) {
        const auto intent = std::filesystem::path(durable_receipt.string() + ".intent");
        const auto temporary = std::filesystem::path(intent.string() + ".tmp");
        if (std::filesystem::exists(intent) || std::filesystem::exists(temporary))
            throw std::runtime_error("publication intent exists; reconcile instead");
        std::random_device random; std::ostringstream token;
        for (int i = 0; i < 8; ++i) token << std::hex << std::setw(8) << std::setfill('0') << static_cast<uint32_t>(random());
        publication_token = token.str();
        std::ofstream out(temporary, std::ios::binary);
        out << receipt_text(request_id, uri, expected) << publication_token << '\n'; out.close();
        if (!out) throw std::runtime_error("cannot stage publication intent");
        publish_local_file(temporary, intent);
    }
    const auto receipt = s3.publish(source, uri, stop, publication_token);
    // After PUT any failure must preserve the source and reservation for recovery.
    if (receipt.bytes != expected.bytes || receipt.sha256 != expected.sha256)
        throw PublicationUncertain("uploaded bytes differ from selection; inspect reserved object");
    PublishedFile file{uri, static_cast<int64_t>(receipt.bytes), receipt.sha256};
    try {
        if (!durable_receipt.empty()) {
            std::ofstream out(staged, std::ios::binary);
            out << receipt_text(request_id, uri, expected); out.close();
            if (!out) throw std::runtime_error("cannot stage publication receipt");
            publish_local_file(staged, durable_receipt);
        }
        if (stop && stop->load()) throw Cancelled();
        catalog.record_published_file(request_id, file);
        if (stop && stop->load()) throw Cancelled();
    } catch (...) {
        throw PublicationUncertain("object uploaded but acknowledgement uncertain; retain reserved object");
    }
    return file;
}
template<class Catalog, class S3>
PublishedFile reconcile_reserved_s3_file(Catalog &catalog, S3 &s3, const std::string &request_id,
    const std::filesystem::path &source, const std::string &uri, const std::filesystem::path &receipt) {
    validate_s3_uri(uri);
    if (catalog.write_state(request_id) != WriteState::Prepared)
        throw CatalogConflict("publication reconciliation requires prepared write");
    const auto owned = catalog.owned_files(request_id);
    if (std::find(owned.begin(), owned.end(), uri) == owned.end())
        throw CatalogConflict("publication reconciliation requires owned reservation");
    const auto expected = fingerprint_local_file(source);
    if (expected.bytes > static_cast<uint64_t>(INT64_MAX)) throw std::runtime_error("publication source too large");
    const bool uncertain = !std::filesystem::exists(receipt);
    const auto evidence = uncertain ? std::filesystem::path(receipt.string() + ".intent") : receipt;
    const auto before = fingerprint_local_file(evidence);
    if (before.bytes == 0 || before.bytes > 65536) throw std::runtime_error("invalid publication receipt size");
    std::ifstream input(evidence, std::ios::binary);
    std::string contents(before.bytes, '\0'); input.read(contents.data(), static_cast<std::streamsize>(contents.size()));
    if (input.gcount() != static_cast<std::streamsize>(contents.size()) || input.peek() != EOF)
        throw std::runtime_error("publication evidence changed");
    const auto prefix = receipt_text(request_id, uri, expected);
    std::string token;
    if (uncertain) {
        if (contents.size() != prefix.size() + 65 || contents.compare(0, prefix.size(), prefix) != 0 || contents.back() != '\n')
            throw std::runtime_error("publication intent identity mismatch");
        token = contents.substr(prefix.size(), 64);
        if (token.find_first_not_of("0123456789abcdef") != std::string::npos)
            throw std::runtime_error("invalid publication intent token");
    } else if (contents != prefix) throw std::runtime_error("publication receipt identity mismatch");
    const auto after = fingerprint_local_file(evidence);
    if (before.bytes != after.bytes || before.sha256 != after.sha256 || !s3.verify(uri, expected, token))
        throw std::runtime_error("publication evidence or remote object changed");
    const PublishedFile file{uri, static_cast<int64_t>(expected.bytes), expected.sha256};
    try { catalog.record_published_file(request_id, file); }
    catch (...) { throw PublicationUncertain("publication acknowledgement replay uncertain; retain receipt"); }
    return file;
}
template<class Catalog, class S3>
LocalReclaimResult reclaim_s3_request(Catalog &catalog, S3 &s3, const std::string &request_id) {
    const auto require = [](bool value, const char *message) {
        if (!value) throw std::runtime_error(std::string("append: ") + message);
    };
    const auto state = catalog.write_state(request_id);
    require(state.has_value(), "unknown write request");
    require(*state != WriteState::Committed, "committed write cannot be reclaimed");
    // Reject mixed-backend requests before abort where possible; recheck the
    // complete fenced set after abort to cover concurrently reserved objects.
    for (const auto &uri : catalog.owned_files(request_id)) validate_s3_uri(uri);
    require(catalog.abort_write(request_id) == WriteState::Aborted, "committed write cannot be reclaimed");
    const auto files = catalog.fence_orphan_files(request_id);
    for (const auto &file : files) {
        validate_s3_uri(file.uri);
        require(file.bytes >= 0, "invalid fenced object size");
    }
    const auto owned = catalog.owned_files(request_id);
    require(files.size() <= owned.size(), "invalid reclamation ownership count");
    LocalReclaimResult result;
    result.retained_reservations = owned.size() - files.size();
    for (const auto &file : files) {
        const auto status = s3.remove(file.uri, {static_cast<uint64_t>(file.bytes), file.sha256});
        if (status == S3Removal::Removed) ++result.removed; else ++result.already_absent;
    }
    return result;
}
} // namespace lemo::file_publication_detail
