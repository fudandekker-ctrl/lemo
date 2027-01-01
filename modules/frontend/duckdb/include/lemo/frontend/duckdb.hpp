#pragma once
#include <string>
namespace lemo {
struct BoundProjectionView;
using ProjectionExporter = std::string (*)(const BoundProjectionView &);
int run_duckdb_frontend(int argc, char **argv, ProjectionExporter exporter);
}
