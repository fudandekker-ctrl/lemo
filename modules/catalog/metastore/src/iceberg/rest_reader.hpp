#pragma once
#include "lemo/catalog/metadata_model.hpp"
#include "lemo/common/environment.hpp"
#include "lemo/common/fingerprint.hpp"
#include <curl/curl.h>
#include <nlohmann/json.hpp>
#include <fstream>
#include <memory>
#include <optional>
#include <set>

namespace lemo::metadata {
// Iceberg REST v1, read-only. The endpoint and credentials are operator
// configuration. A mount supplies only its authorized storage root.
class RestReader {
    using Json = nlohmann::json;
    using Handle = std::unique_ptr<CURL, decltype(&curl_easy_cleanup)>;
    Handle curl_{curl_easy_init(), curl_easy_cleanup};
    std::string base_;
    std::string token_;

    static size_t append(char *data, size_t size, size_t count, void *target) noexcept {
        auto &result = *static_cast<std::string *>(target);
        if (size != 1 || count > 16 * 1024 * 1024 - result.size()) return 0;
        try { result.append(data, count); } catch (...) { return 0; }
        return count;
    }
    static void check(bool ok, const char *message = "invalid Iceberg REST response") {
        if (!ok) throw MetadataError(MetadataErrorCode::IO, message);
    }
    std::string encode(const std::string &s) const {
        check(s.size() < 16384);
        std::unique_ptr<char, decltype(&curl_free)> value(curl_easy_escape(curl_.get(), s.data(), int(s.size())), curl_free);
        check(bool(value));
        return value.get();
    }
    Json get(const std::string &path) const {
        std::string result;
        auto option = [&](CURLoption key, auto value) { check(curl_easy_setopt(curl_.get(), key, value) == CURLE_OK); };
        option(CURLOPT_URL, (base_ + path).c_str());
        option(CURLOPT_FOLLOWLOCATION, 0L);
        option(CURLOPT_NOSIGNAL, 1L);
        option(CURLOPT_CONNECTTIMEOUT, 5L);
        option(CURLOPT_TIMEOUT, 30L);
        option(CURLOPT_WRITEFUNCTION, &append);
        option(CURLOPT_WRITEDATA, &result);
        if (!token_.empty()) {
            option(CURLOPT_HTTPAUTH, long(CURLAUTH_BEARER));
            option(CURLOPT_XOAUTH2_BEARER, token_.c_str());
        }
        check(curl_easy_perform(curl_.get()) == CURLE_OK, "Iceberg REST request failed");
        long status = 0;
        check(curl_easy_getinfo(curl_.get(), CURLINFO_RESPONSE_CODE, &status) == CURLE_OK);
        if (status == 404) throw MetadataError(MetadataErrorCode::NotFound, "Iceberg REST resource not found");
        if (status == 401 || status == 403)
            throw MetadataError(MetadataErrorCode::PermissionDenied, "Iceberg REST access denied");
        check(status == 200, "Iceberg REST unexpected HTTP status");
        auto doc = Json::parse(result, nullptr, false);
        check(doc.is_object());
        return doc;
    }
    template<class Add> void pages(const std::string &path, const char *key, Add add) const {
        std::set<std::string> tokens;
        std::string token;
        do {
            auto doc = get(path + "?pageToken=" + encode(token));
            check(doc[key].is_array());
            for (const auto &row : doc.at(key)) add(row);
            if (doc["next-page-token"].is_null()) return;
            check(doc.at("next-page-token").is_string());
            token = doc.at("next-page-token").get<std::string>();
            check(tokens.size() < 1000 && tokens.insert(token).second, "invalid Iceberg REST pagination");
        } while (!token.empty());
    }
  public:
    explicit RestReader(const std::string &warehouse) {
        auto endpoint = get_environment("LEMO_METADATA_ICEBERG_REST_ENDPOINT");
        check(curl_ && endpoint, "Iceberg REST endpoint not configured");
        base_ = endpoint;
        check((base_.starts_with("https://") || base_.starts_with("http://127.0.0.1:")) &&
              base_.find_first_of("@?#\\\r\n") == base_.npos && !base_.ends_with("/"),
              "Iceberg REST requires an HTTPS endpoint or loopback test server");
        if (auto file = get_environment("LEMO_METADATA_ICEBERG_REST_TOKEN_FILE")) {
            std::ifstream input(file);
            check(bool(std::getline(input, token_)) && !token_.empty() && token_.size() <= 16384 &&
                  token_.find_first_of("\r\n") == token_.npos, "invalid Iceberg REST token file");
        }
        base_ += "/v1";
        auto config = get("/config?warehouse=" + encode(warehouse));
        std::string prefix;
        for (auto key : {"defaults", "overrides"}) {
            if (!config.contains(key)) continue;
            check(config[key].is_object());
            if (config[key].contains("prefix")) {
                check(config[key]["prefix"].is_string());
                prefix = config[key]["prefix"].get<std::string>();
            }
        }
        if (!prefix.empty()) {
            check(prefix.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-/." ) == prefix.npos &&
                  prefix.find("..") == prefix.npos && !prefix.starts_with("/") && !prefix.ends_with("/"),
                  "unsupported Iceberg REST prefix");
            base_ += "/" + prefix;
        }
    }
    std::vector<std::string> list(const std::string &ns = {}) const {
        std::set<std::string> names;
        if (ns.empty()) {
            pages("/namespaces", "namespaces", [&](const Json &row) {
                check(row.is_array() && !row.empty() && row[0].is_string());
                if (row.size() == 1) names.insert(row[0].get<std::string>());
            });
        } else {
            pages("/namespaces/" + encode(ns) + "/tables", "identifiers", [&](const Json &row) {
                check(row.is_object() && row.contains("namespace") && row.at("namespace") == Json::array({ns}) &&
                      row.contains("name") && row.at("name").is_string());
                names.insert(row.at("name").get<std::string>());
            });
        }
        return {names.begin(), names.end()};
    }
    // REST has no Hadoop version counter. This positive selector is only a
    // lookup key. The caller also compares the full URI, UUID and snapshot ID.
    static int64_t revision(const std::string &uri) {
        return 1 + std::stoll(fingerprint_bytes(uri).sha256.substr(0, 15), nullptr, 16);
    }
    struct Definition {
        std::string uri, uuid, location;
        std::optional<int64_t> schema, snapshot;
    };
    Definition load(const MetadataTable &t, const std::string &requested,
                    int64_t fixed, const std::string &root) const {
        auto response = get("/namespaces/" + encode(t.ns) + "/tables/" + encode(t.name));
        auto &metadata = response["metadata"];
        check(response["metadata-location"].is_string() && metadata.is_object() && metadata["location"].is_string()
              && metadata["table-uuid"].is_string());
        const auto location = metadata.at("location").get<std::string>();
        check(location.starts_with(root + "/"), "Iceberg REST table outside warehouse");
        const auto head = response.at("metadata-location").get<std::string>();
        std::set<std::string> versions{head};
        if ((!requested.empty() || fixed) && metadata.contains("metadata-log")) {
            check(metadata["metadata-log"].is_array());
            for (auto &entry : metadata["metadata-log"]) {
                check(entry.is_object() && entry["metadata-file"].is_string());
                versions.insert(entry["metadata-file"].get<std::string>());
            }
        }
        std::string selected;
        for (const auto &uri : versions) {
            if ((!requested.empty() && requested != uri) || (fixed && revision(uri) != fixed)) continue;
            check(selected.empty(), "ambiguous Iceberg REST definition");
            selected = uri;
        }
        if (selected.empty()) throw MetadataError(MetadataErrorCode::Conflict, "Iceberg REST version no longer available");
        check(selected.starts_with(location + "/metadata/") && selected.ends_with(".metadata.json"),
              "unsupported Iceberg REST metadata location");
        Definition result{selected, metadata.at("table-uuid").get<std::string>(), location, {}, {}};
        // LoadTable describes the current definition only. Historical versions
        // are checked against the original binding by the resolver.
        if (selected == head) {
            check(metadata["current-schema-id"].is_number_integer());
            result.schema = metadata.at("current-schema-id").get<int64_t>();
            const auto &snapshot = metadata["current-snapshot-id"];
            check(snapshot.is_null() || snapshot.is_number_integer());
            result.snapshot = snapshot.is_null() ? -1 : snapshot.get<int64_t>();
        }
        return result;
    }
};
} // namespace lemo::metadata
