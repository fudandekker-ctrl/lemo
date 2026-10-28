#include "cspark/catalog/catalog_service.hpp"
#include "cspark/table/internal.hpp"
#include "cspark/table/table.hpp"
#include "cspark/plan/bound_plan.hpp"
#include <charconv>
#include <fstream>
#include <iostream>

// Own the fixed source descriptor for one test request, without parsing SQL.
int main(int argc, char **argv) {
    using namespace cspark;
    try {
        if (argc != 6) throw std::invalid_argument("ENDPOINT TABLE latest|REVISION INPUT|- OUTPUT");
        TableDefinition source;
        if (std::string(argv[4]) != "-") source = discover_parquet_table({argv[4]});
        else {
            std::optional<int64_t> revision;
            const std::string text = argv[3];
            if (text != "latest") {
                int64_t value = 0;
                const auto parsed = std::from_chars(text.data(), text.data() + text.size(), value);
                if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size() || value <= 0)
                    throw std::invalid_argument("invalid fixture revision");
                revision = value;
            }
            CatalogClient catalog(Endpoint::parse(argv[1]));
            source = InternalTableFormat{}.plan(catalog.load(argv[2], revision), LocalFileIO{}).table;
        }
        const auto bound = source_binding("t", source);
        std::ofstream out(argv[5]); out << encode_bound_plan(bound);
        if (!out) throw std::runtime_error("cannot write internal fixture");
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
