// Structural capability probe only: relation stubs are not TPC-H schemas.
#include "cspark/sql.hpp"
#include "pg_query.h"
#include <fstream>
#include <iostream>
#include <sstream>

int main(int argc, char **argv) {
    if (argc != 2) return 2;
    std::ifstream input(argv[1]);
    if (!input) return 2;
    std::ostringstream buffer;
    buffer << input.rdbuf();
    const auto sql = buffer.str();
    auto parsed = pg_query_parse_protobuf(sql.c_str());
    if (parsed.error) {
        std::cout << "parse_error\n" << parsed.error->message << '\n';
        pg_query_free_protobuf_parse_result(parsed);
        return 0;
    }
    pg_query_free_protobuf_parse_result(parsed);
    cspark::TableCatalog catalog;
    for (const auto *name : {"lineitem", "orders", "customer", "supplier", "part", "partsupp", "nation", "region"}) {
        cspark::TableDefinition table;
        table.empty_source = true;
        catalog.emplace(name, table);
    }
    try {
        const auto logical = cspark::bind_sql(sql, catalog);
        std::cout << "bind_passed_with_stubs\n";
        // Never lower/execute a query against these diagnostic relation stubs.
        (void)logical;
    } catch (const std::exception &error) {
        std::cout << "bind_rejected_with_stubs\n" << error.what() << '\n';
    }
}
