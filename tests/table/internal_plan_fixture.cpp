#include "cspark/catalog/catalog_service.hpp"
#include "cspark/table/internal.hpp"
#include "cspark/table/table.hpp"
#include "cspark/plan/bound_plan.hpp"
#include <charconv>
#include <fstream>
#include <iostream>


namespace {
cspark::BoundPlan native_rows(const cspark::TableDefinition &source) {
    using namespace cspark;
    BoundPlan plan;plan.format_version=3;plan.native_query=true;plan.native_query_version=19;plan.native_root=1;plan.relational=LogicalPlan{};
    TableDefinition binding;binding.schema=source.schema;binding.snapshot=source.snapshot;
    plan.relational->relations={{1,"t","s1",binding}};
    NativeQueryBlock block;block.inputs={{1,0,"s1",source.schema}};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;block.output_schema=source.schema;
    for(const auto &field:source.schema)block.projections.push_back({field.name,bind_column(1,"s1",source.schema,field.name)});
    plan.native_blocks={block};plan.relational->output_schema=source.schema;return plan;
}
}

// Own the fixed source descriptor for one test request, without parsing SQL.
int main(int argc, char **argv) {
    using namespace cspark;
    try {
        if ((argc != 6 && argc != 7) || (argc==7 && std::string(argv[6])!="--native")) throw std::invalid_argument("ENDPOINT TABLE latest|REVISION INPUT|- OUTPUT");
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
        const auto bound = argc==7?native_rows(source):source_binding("t", source);
        std::ofstream out(argv[5]); out << encode_bound_plan(bound);
        if (!out) throw std::runtime_error("cannot write internal fixture");
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
