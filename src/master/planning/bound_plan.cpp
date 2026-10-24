#include "cspark/master/planning.hpp"
#include "cspark/plan/bound_semantics.hpp"
#include "bound_aggregation.hpp"
#include "graph_builder.hpp"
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
    validate_bound_plan(p);
    if(p.graph) {
        using namespace typed_lowering;
        GraphBuilder builder;std::map<uint32_t,uint32_t> data;std::map<uint32_t,bool> single;
        const auto &graph=p.graph->operators;
        std::map<uint32_t,const LocalPlanNode *> nodes;for(const auto &n:graph.nodes)nodes.emplace(n.id,&n);
        for(auto id:validate_local_plan(graph)) {
            const auto &node=*nodes.at(id);
            if(node.kind==LocalNodeKind::Input) {
                const auto relation=std::find_if(p.graph->sources.begin(),p.graph->sources.end(),[&](const auto &s){return s.id==node.input_port;});
                const auto actual=sources.find(relation->table);require(actual!=sources.end(),"unresolved graph source");
                require(actual->second.schema==relation->definition.schema,"stale graph source Schema");
                require(bool(actual->second.snapshot)==bool(relation->definition.snapshot),"graph snapshot mode");
                if(relation->definition.snapshot){const auto &a=*actual->second.snapshot,&b=*relation->definition.snapshot;require(a.table_id==b.table_id && a.metadata_uri==b.metadata_uri && a.catalog_revision==b.catalog_revision && a.snapshot_id==b.snapshot_id,"stale graph snapshot");}
                data[id]=builder.source(actual->second,node.schema);single[id]=false;continue;
            }
            // Reuse the established partial/merge aggregate implementation.
            // Multi-key groups initially repartition complete groups below.
            if(node.kind==LocalNodeKind::Aggregate && node.expressions.size()<=1 && !node.aggregates.empty()) {
                AggregateQuery query;const auto groups=node.expressions.size();
                if(groups)query.group=AggregateGroup{node.schema[0],node.expressions[0]};
                for(size_t i=0;i<node.aggregates.size();++i)query.aggregates.push_back({node.aggregates[i].kind,node.schema[groups+i],node.aggregates[i].argument});
                query.output_schema=node.schema;for(const auto &f:node.schema)query.outputs.push_back(column(f));
                data[id]=append_aggregation(builder,data.at(node.children[0]),query,partitions);
                single[id]=groups==0;continue;
            }
            LocalPlan fragment;fragment.version=graph.version;std::vector<DatasetInput> deps;
            for(uint32_t i=0;i<node.children.size();++i){
                const auto parent=node.children[i];const auto schema=nodes.at(parent)->schema;
                fragment.inputs.push_back({i,schema});LocalPlanNode leaf;leaf.id=i;leaf.input_port=i;leaf.schema=schema;fragment.nodes.push_back(leaf);
                deps.push_back({data.at(parent),i,DataDistribution::Preserve,0});
            }
            auto operation=node;operation.id=fragment.nodes.size();operation.children.clear();operation.input_port=0;
            for(uint32_t i=0;i<node.children.size();++i)operation.children.push_back(i);
            fragment.nodes.push_back(operation);fragment.outputs={{0,operation.id,true}};
            const auto contract=operator_contract(node.kind);
            single[id]=node.children.size()==1 && single.at(node.children[0]);
            if(contract.scope==OperatorScope::Global) {
                if(!single[id])deps[0].distribution=DataDistribution::Gather;
                single[id]=true;
            } else if(node.kind==LocalNodeKind::Aggregate) {
                if(node.expressions.empty() || node.expressions.front()->kind!=ExpressionKind::Column){deps[0].distribution=DataDistribution::Gather;single[id]=true;}
                else {deps[0].distribution=DataDistribution::Hash;deps[0].key_field=node.expressions.front()->column_id;single[id]=false;}
            } else if(node.kind==LocalNodeKind::InnerJoin) {
                const auto keys=equi_join_keys(*node.predicate);require(bool(keys),"Join requires a cross-input equi key");
                deps[0].distribution=DataDistribution::Hash;deps[0].key_field=keys->first->column_id;
                deps[1].distribution=DataDistribution::Hash;deps[1].key_field=keys->second->column_id;
                if(strategy==JoinStrategy::BroadcastRight){deps[0].distribution=DataDistribution::Preserve;deps[1].distribution=DataDistribution::Broadcast;}
                single[id]=false;
            } else require(contract.scope==OperatorScope::Partition,"missing distribution rule");
            data[id]=builder.apply(std::move(fragment),std::move(deps)).front();
        }
        auto result=builder.finish(data.at(graph.outputs.front().node));result.strategy_reason="operator contracts: hash Join/group, Gather global operators";return result;
    }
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
ExecutionPlan lower_bound_plan(const BoundPlan &p,const TableCatalog &sources,uint32_t partitions,JoinStrategy strategy,ScanPlanningOptions scan) {
    return compile_rdd_graph(build_bound_rdds(p,sources,partitions,strategy,scan));
}
} // namespace cspark
