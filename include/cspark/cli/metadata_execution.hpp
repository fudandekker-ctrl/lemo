#pragma once
#include "cspark/catalog/metadata_client.hpp"
#include "cspark/protocol/task.hpp"
namespace cspark {
bool run_metadata_cli(int argc, char **argv);
MetadataWrite read_metadata_write(const std::filesystem::path &job);
// Durable handoff lives outside disposable query sessions. Recovery never
// recomputes SQL or changes the original selected Attempt set.
void prepare_metadata_output(const Endpoint &, const std::filesystem::path &, const MetadataWrite &);
MetadataRead commit_metadata_output(const Endpoint &, const std::filesystem::path &,
    const MetadataWrite &, const std::vector<ResultManifest> &);
}
