#include "aggregate_semantics.hpp"
#include "../../legacy_planning_api.hpp"
#include "cspark/plan/bound_semantics.hpp"
#include "bound_aggregation.hpp"
#include "cspark/master/relational_planning.hpp"
#include <algorithm>
#include <stdexcept>

namespace cspark {
namespace {
void require(bool ok, const std::string &message) {
    if (!ok) throw std::invalid_argument("bound plan: " + message);
}
const ColumnField &field(const Schema &schema, uint32_t id) {
    const auto it = std::find_if(schema.begin(), schema.end(), [&](const auto &f) { return f.id == id; });
    require(it != schema.end(), "unknown field ID"); return *it;
}
}
DatasetGraph build_bound_dataset(const BoundPlan &p, const TableCatalog &sources, uint32_t partitions,JoinStrategy strategy,ScanPlanningOptions scan) {
    require(!p.native_query, "native Query must use native binding, not legacy lowering");
    validate_bound_plan(p);
    if(p.graph) return plan_bound_graph(p,sources,partitions,strategy).graph;
    if(p.format_version==3) {
        auto logical=*p.relational;
        for(auto &relation:logical.relations) {
            const auto found=sources.find(relation.table);require(found!=sources.end(),"unresolved relational source");
            const auto schema=relation.definition.schema;const auto snapshot=relation.definition.snapshot;
            const auto &actual=found->second;
            require(actual.schema==schema,"stale relational source schema");
            require(bool(actual.snapshot)==bool(snapshot),"relational source snapshot mode mismatch");
            if(snapshot) {
                const auto &a=*snapshot,&b=*actual.snapshot;
                require(a.table_id==b.table_id && a.catalog_revision==b.catalog_revision && a.snapshot_id==b.snapshot_id && a.metadata_uri==b.metadata_uri,"stale relational snapshot");
            }
            relation.definition=actual;
        }
        return build_logical_dataset(logical,partitions,strategy,scan);
    }
    require(strategy==JoinStrategy::Shuffle || strategy==JoinStrategy::Auto,"Join strategy requires a multi-source query");
    auto it = sources.find(p.source_name); require(it != sources.end(), "unresolved source");
    const auto &source = it->second;
    require(bool(source.snapshot) == bool(p.snapshot), "source snapshot mode mismatch");
    if (p.snapshot) {
        const auto &a = *p.snapshot, &b = *source.snapshot;
        require(a.table_id == b.table_id && a.catalog_revision == b.catalog_revision && a.snapshot_id == b.snapshot_id && a.metadata_uri == b.metadata_uri, "stale source snapshot");
    }
    require(source.schema.size() == p.source_schema.size(), "source schema width mismatch");
    for (const auto &f : p.source_schema) {
        const auto &actual = field(source.schema, f.id);
        require(actual.name == f.name && actual.type == f.type && (!actual.nullable || f.nullable), "stale source field");
    }
    return build_bound_compute_graph(p,source,partitions);
}
RDDGraph build_bound_rdds(const BoundPlan &p,const TableCatalog &sources,uint32_t partitions,JoinStrategy strategy,ScanPlanningOptions scan) {
    return plan_rdds(build_bound_dataset(p,sources,partitions,strategy,scan),partitions,scan);
}
ExecutionPlan lower_bound_plan(const BoundPlan &p,const TableCatalog &sources,uint32_t partitions,JoinStrategy strategy,ScanPlanningOptions scan,RelationalOptimizerOptions optimizer) {
    if(p.graph) {
        validate_bound_plan(p);
        return compile_bound_graph(p,sources,partitions,strategy,scan,optimizer).plan;
    }
    return compile_rdd_graph(build_bound_rdds(lower_bound_aggregate_semantics(p),sources,partitions,strategy,scan));
}
} // namespace cspark
