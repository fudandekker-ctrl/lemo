#include "service.hpp"
#include <filesystem>
#include <iostream>
#include <unistd.h>
int main() {
    auto root =
        std::filesystem::temp_directory_path() / ("cspark-metadata-runtime-" + std::to_string(getpid()));
    try {
        cspark::metadata::Service service(root);
        auto result = service.request("CSPARK_METADATA 1 acquire");
        if (result.rfind("CSPARK_METADATA_ERROR ", 0) != 0)
            return 1;
        std::cout << result << '\n';
        auto catalogs = service.request("CSPARK_METADATA 1 catalog-list");
        if (catalogs.find("local") == std::string::npos)
            return 1;
    } catch (const std::exception &e) {
        std::cerr << e.what() << '\n';
        return 1;
    }
    std::filesystem::remove_all(root);
}
