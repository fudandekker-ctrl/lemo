#include "lemo/storage/file_io_engine.hpp"
#include <iostream>
#include <string>
#include <vector>

namespace {
void require(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
void rejects(const std::string &uri, const char *expected) {
    lemo::S3FileIO io;
    for (unsigned operation = 0; operation < 3; ++operation) {
        bool rejected = false;
        try {
            if (operation == 0) (void)io.canonical_uri(uri);
            else if (operation == 1) (void)io.scan_location(uri);
            else (void)io.read_metadata(uri);
        } catch (const std::invalid_argument &error) {
            rejected = std::string(error.what()) == expected;
        }
        require(rejected, "S3 FileIO did not reject the URI before access");
    }
}
}
int main(int argc, char **argv) {
    try {
        require(argc == 2, "expected an S3FileIO case");
        const std::string name = argv[1];
        constexpr auto exact = "expected exact s3://bucket/key without query or glob";
        if (name == "identity") {
            lemo::S3FileIO io;
            const std::string uri = "s3://bucket-name/key with 'quotes'/metadata.json";
            require(io.canonical_uri(uri) == uri && io.scan_location(uri) == uri,
                "S3 FileIO changed object identity");
        } else if (name == "missing-object") {
            for (const auto *uri : {"", "s3://bucket", "s3://bucket/", "s3:///key", "file:///tmp/key"})
                rejects(uri, exact);
        } else if (name == "unsafe-selector") {
            for (const auto suffix : {"?version=1", "#fragment", "*", "[0]", "\n"})
                rejects(std::string("s3://bucket/key") + suffix, exact);
            rejects(std::string("s3://bucket/key\0tail", 20), exact);
        } else if (name == "invalid-bucket") {
            for (const auto *uri : {"s3://Bucket/key", "s3://bad_bucket/key"})
                rejects(uri, "invalid S3 bucket name");
        } else {
            throw std::runtime_error("unknown S3FileIO case");
        }
        std::cout << "PASS " << name << '\n';
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
