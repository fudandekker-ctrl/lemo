#pragma once
#include "cspark/plan/logical.hpp"
#include "cspark/protocol/local_plan.hpp"

namespace cspark {
// Schema-aware data definitions. Execution partitions and lineage live in RDDGraph.
enum class DataDistribution { Preserve, Hash, Gather, Broadcast, Range };
// Compilation policy only. Correctness checks and explicit shared output
// contracts are never disabled; runtime plans carry the selected graph.
struct PhysicalOptimizationOptions {
    bool hash_satisfaction = true, single_satisfaction = true;
    bool semi_hash_propagation = true, aggregate_hash_propagation = true;
    bool exchange_reuse = true, aggregate_exchange_reuse = true;
    bool bucket_reuse = true, source_packing_reuse = true;
    bool composite_hash_satisfaction = false;
    bool auto_map_join = true; // Initial broadcast selection from fixed-source statistics; explicitly disable if needed.
};
struct DatasetInput {
    uint32_t dataset_id = 0, port = 0;
    DataDistribution distribution = DataDistribution::Preserve;
    uint32_t key_field = 0;
    uint32_t buckets = 0; // Hash/Range requirement; zero uses the planning default.
};
struct DatasetOutput { uint32_t port = 0, dataset_id = 0; };
struct Dataset {
    uint32_t id = 0;
    Schema schema;
    std::optional<TableDefinition> source;
    bool shared_materialization = false;
    std::string source_identity = {}; // Compilation-only stable catalog binding; no runtime/wire identity.
};
struct DatasetOperator {
    uint32_t id = 0;
    LocalPlan computation;
    std::vector<DatasetInput> inputs;
    std::vector<DatasetOutput> outputs;
};
struct DatasetGraph {
    std::vector<Dataset> datasets;
    std::vector<DatasetOperator> operators;
    uint32_t result_dataset = 0;
    std::string strategy_reason;
    PhysicalOptimizationOptions optimizations;
};
// Structural validation is independent of physical source splitting and placement.
void validate_dataset_graph(const DatasetGraph &graph);
} // namespace cspark
