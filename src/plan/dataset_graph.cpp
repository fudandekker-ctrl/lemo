#include "cspark/plan/rdd.hpp"
#include "cspark/plan/partition_keys.hpp"
#include "cspark/storage/uri.hpp"
#include <algorithm>
#include <functional>
#include <map>
#include <set>
#include <stdexcept>

namespace cspark {
namespace {
void require(bool ok,const char *message) {
    if(!ok) throw std::invalid_argument(std::string("dataset graph: ")+message);
}
}
std::vector<uint32_t> rdd_parents(const RDDDependency &dependency,uint32_t child,const std::vector<uint32_t> &parents) {
    if(!dependency.partition_map.empty()) {
        auto found=std::find_if(dependency.partition_map.begin(),dependency.partition_map.end(),[&](const auto &p){return p.partition==child;});
        require(found!=dependency.partition_map.end(),"missing child partition mapping"); return found->parents;
    }
    if(dependency.kind==DependencyKind::Broadcast || dependency.kind==DependencyKind::Gather) return parents;
    return {child};
}
std::vector<RDDFieldOrigin> rdd_field_origins(const LocalPlan &plan,uint32_t node_id,uint32_t field) {
    const auto node=std::find_if(plan.nodes.begin(),plan.nodes.end(),[&](const auto &n){return n.id==node_id;});
    if(node->kind==LocalNodeKind::Input)return {{node->input_port,field}};
    if(node->kind==LocalNodeKind::Filter || node->kind==LocalNodeKind::Sort || node->kind==LocalNodeKind::Limit || node->kind==LocalNodeKind::LocalTopK)return rdd_field_origins(plan,node->children[0],field);
    if(is_window_node(node->kind)){
        const auto child=std::find_if(plan.nodes.begin(),plan.nodes.end(),[&](const auto &n){return n.id==node->children[0];});
        if(std::any_of(child->schema.begin(),child->schema.end(),[&](const auto &f){return f.id==field;}))return rdd_field_origins(plan,child->id,field);
        return {};
    }
    if(node->kind==LocalNodeKind::UnionAll) {
        std::vector<RDDFieldOrigin> result;
        for(auto child:node->children) {auto source=rdd_field_origins(plan,child,field);if(source.empty())return {};result.insert(result.end(),source.begin(),source.end());}
        return result;
    }
    auto f=std::find_if(node->schema.begin(),node->schema.end(),[&](const auto &column){return column.id==field;});
    const auto index=static_cast<size_t>(f-node->schema.begin());
    if(index>=node->expressions.size())return {};
    const auto &e=node->expressions[index];
    if(e->kind!=ExpressionKind::Column)return {};
    // NULL synthesis changes the value domain of the non-preserved side.
    if(node->kind==LocalNodeKind::FullJoin || (node->kind==LocalNodeKind::LeftJoin && e->relation_id==1) ||
       (node->kind==LocalNodeKind::RightJoin && e->relation_id==0))return {};
    return rdd_field_origins(plan,node->children[e->relation_id],e->column_id);
}
void validate_dataset_graph(const DatasetGraph &graph) {
    require(!graph.datasets.empty() && graph.datasets.size()<=10000 && graph.operators.size()<=10000,"data graph size");
    std::map<uint32_t,const Dataset *> datasets;
    std::map<uint32_t,const DatasetOperator *> producers;
    std::set<uint32_t> operators;
    for(const auto &dataset:graph.datasets) {
        require(dataset.id && datasets.emplace(dataset.id,&dataset).second,"duplicate Dataset");validate_schema(dataset.schema);
        if(dataset.source) {
            const auto &actual=dataset.source->schema;
            require(actual.size()==dataset.schema.size(),"source Schema width");
            for(size_t i=0;i<actual.size();++i)require(actual[i].id==dataset.schema[i].id && actual[i].name==dataset.schema[i].name &&
                actual[i].type==dataset.schema[i].type && (dataset.schema[i].nullable || !actual[i].nullable),"source Schema mismatch");
        }
    }
    for(const auto &op:graph.operators) {
        require(operators.insert(op.id).second,"duplicate data Operator");validate_local_plan(op.computation);
        require(op.inputs.size()==op.computation.inputs.size() && op.outputs.size()==op.computation.outputs.size(),"data port count");
        std::set<uint32_t> inputs,outputs;
        for(const auto &input:op.inputs) {
            require(datasets.count(input.dataset_id) && inputs.insert(input.port).second,"data input identity");
            auto port=std::find_if(op.computation.inputs.begin(),op.computation.inputs.end(),[&](const auto &p){return p.id==input.port;});
            require(port!=op.computation.inputs.end() && port->schema==datasets.at(input.dataset_id)->schema,"data input Schema");
            require(input.distribution==DataDistribution::Preserve || input.distribution==DataDistribution::Hash ||
                input.distribution==DataDistribution::Gather || input.distribution==DataDistribution::Broadcast || input.distribution==DataDistribution::Range,"data distribution");
            require(input.buckets<=10000 && (!input.buckets || input.distribution==DataDistribution::Hash || input.distribution==DataDistribution::Range),"invalid requested bucket count");
            require((input.distribution==DataDistribution::Hash || input.distribution==DataDistribution::Range) || !input.key_field,"key on non-Hash requirement");
        }
        for(const auto &output:op.outputs) {
            require(datasets.count(output.dataset_id) && outputs.insert(output.port).second &&
                !datasets.at(output.dataset_id)->source && producers.emplace(output.dataset_id,&op).second,"data generator");
            auto port=std::find_if(op.computation.outputs.begin(),op.computation.outputs.end(),[&](const auto &p){return p.id==output.port;});
            require(port!=op.computation.outputs.end(),"data output port");
            auto node=std::find_if(op.computation.nodes.begin(),op.computation.nodes.end(),[&](const auto &n){return n.id==port->node;});
            require(node->schema==datasets.at(output.dataset_id)->schema,"data output Schema");
        }
    }
    require(datasets.count(graph.result_dataset),"missing data result");
    std::map<uint32_t,unsigned> colors;
    std::function<void(uint32_t,unsigned)> visit=[&](uint32_t id,unsigned depth) {
        require(depth<256 && colors[id]!=1,"cyclic/deep data graph");if(colors[id]==2)return;colors[id]=1;
        if(!datasets.at(id)->source) {
            require(producers.count(id),"data without source or generator");
            for(const auto &input:producers.at(id)->inputs)visit(input.dataset_id,depth+1);
        }
        colors[id]=2;
    };
    for(const auto &entry:datasets)visit(entry.first,0);
}
void validate_rdd_graph(const RDDGraph &graph) {
    require(!graph.rdds.empty() && graph.rdds.size()<=10000 && graph.operators.size()<=10000 && graph.exchanges.size()<=10000,"graph size");
    std::map<uint32_t,const RDD *> datasets;
    std::map<uint32_t,const RDDOperator *> producers;
    std::map<uint32_t,const RDDExchange *> exchanges;
    uint64_t partitions=0, mappings=0;
    for(const auto &dataset:graph.rdds) {
        require(datasets.emplace(dataset.id,&dataset).second,"duplicate dataset"); validate_schema(dataset.schema);
        require(!dataset.partitions.empty() && dataset.partitions.size()<=10000,"invalid logical partition domain");
        partitions+=dataset.partitions.size(); require(partitions<=100000,"partition metadata limit");
        std::set<uint32_t> ids;
        for(auto id:dataset.partitions) require(ids.insert(id).second,"duplicate logical partition");
    }
    require(datasets.count(graph.result_rdd),"missing result Dataset");
    std::set<uint32_t> operator_ids;
    for(const auto &op:graph.operators) {
        require(operator_ids.insert(op.id).second,"duplicate Operator"); validate_local_plan(op.local_plan);
        require(op.inputs.size()==op.local_plan.inputs.size() && op.outputs.size()==op.local_plan.outputs.size(),"Operator port count");
        std::set<uint32_t> output_ports;
        const std::vector<uint32_t> *domain=nullptr;
        for(const auto &output:op.outputs) {
            require(output_ports.insert(output.port).second && datasets.count(output.rdd_id) && producers.emplace(output.rdd_id,&op).second,"duplicate output/generator");
            const auto &dataset=*datasets.at(output.rdd_id);
            require(dataset.source_partitions.empty(),"generated Dataset also has source ranges");
            auto port=std::find_if(op.local_plan.outputs.begin(),op.local_plan.outputs.end(),[&](const auto &p){return p.id==output.port;});
            require(port!=op.local_plan.outputs.end(),"unknown Operator output port");
            auto node=std::find_if(op.local_plan.nodes.begin(),op.local_plan.nodes.end(),[&](const auto &n){return n.id==port->node;});
            require(node->schema==dataset.schema,"output Dataset schema mismatch");
            require(!domain || *domain==dataset.partitions,"multi-output logical partition domains differ"); domain=&dataset.partitions;
        }
    }
    for(const auto &exchange:graph.exchanges) {
        require(exchanges.emplace(exchange.id,&exchange).second && datasets.count(exchange.rdd_id),"invalid/duplicate Exchange");
        require(exchange.buckets>0 && exchange.buckets<=10000,"Exchange bucket count");
        if(partitioned_exchange(exchange.kind)) {
            const auto &schema=datasets.at(exchange.rdd_id)->schema;
            require(std::any_of(schema.begin(),schema.end(),[&](const auto &f){return f.id==exchange.key_field;}),"unknown Hash key");
        } else require((exchange.kind==ExchangeKind::Broadcast || exchange.kind==ExchangeKind::Gather) &&
            exchange.buckets==1 && !exchange.key_field,"non-Hash Exchange layout");
    }
    std::set<uint32_t> used_exchanges;
    for(const auto &op:graph.operators) {
        const auto &children=datasets.at(op.outputs.front().rdd_id)->partitions;
        std::set<uint32_t> ports;
        for(const auto &dependency:op.inputs) {
            require(ports.insert(dependency.port).second && datasets.count(dependency.rdd_id),"unknown/duplicate Operator input");
            const auto &parent=*datasets.at(dependency.rdd_id);
            auto port=std::find_if(op.local_plan.inputs.begin(),op.local_plan.inputs.end(),[&](const auto &p){return p.id==dependency.port;});
            require(port!=op.local_plan.inputs.end() && port->schema==parent.schema,"input Dataset schema mismatch");
            std::vector<uint32_t> parent_domain=parent.partitions;
            if(dependency.kind==DependencyKind::Narrow) require(!dependency.exchange,"narrow dependency has Exchange");
            else {
                auto found=exchanges.find(dependency.exchange);
                require(found!=exchanges.end() && found->second->rdd_id==dependency.rdd_id,"Exchange source mismatch");
                auto kind=found->second->kind;
                require((dependency.kind==DependencyKind::HashExchange && kind==ExchangeKind::Hash) || (dependency.kind==DependencyKind::RangeExchange && kind==ExchangeKind::Range) ||
                    (dependency.kind==DependencyKind::Gather && kind==ExchangeKind::Gather) ||
                    (dependency.kind==DependencyKind::Broadcast && kind==ExchangeKind::Broadcast),"dependency/Exchange kind mismatch");
                used_exchanges.insert(dependency.exchange);
                if(partitioned_exchange(kind)) {
                    parent_domain.clear(); for(uint32_t i=0;i<found->second->buckets;++i) parent_domain.push_back(i);
                }
                if(kind==ExchangeKind::Gather) require(children.size()==1,"Gather has multiple consumer partitions");
            }
            std::set<uint32_t> child_ids;
            for(const auto &mapping:dependency.partition_map) {
                require(child_ids.insert(mapping.partition).second && std::find(children.begin(),children.end(),mapping.partition)!=children.end(),"invalid/duplicate mapping child");
                mappings+=mapping.parents.size()+1; require(mappings<=100000,"mapping metadata limit");
            }
            require(dependency.partition_map.empty() || child_ids.size()==children.size(),"incomplete child mapping");
            std::set<uint32_t> used_parents;
            for(auto child:children) {
                const auto selected=rdd_parents(dependency,child,parent_domain);
                std::set<uint32_t> unique;
                for(auto parent_id:selected) {
                    require(std::find(parent_domain.begin(),parent_domain.end(),parent_id)!=parent_domain.end() && unique.insert(parent_id).second,"unknown/duplicate parent partition");
                    require(used_parents.insert(parent_id).second || dependency.kind==DependencyKind::Broadcast,"parent partition feeds multiple children");
                }
                if(dependency.kind==DependencyKind::Broadcast || dependency.kind==DependencyKind::Gather)
                    require(unique==std::set<uint32_t>(parent_domain.begin(),parent_domain.end()),"incomplete Broadcast/Gather mapping");
                if(dependency.kind==DependencyKind::HashExchange || dependency.kind==DependencyKind::RangeExchange) require(!selected.empty(),"empty Shuffle bucket mapping");
            }
            // This fixed-plan implementation does not silently prune partitions.
            require(used_parents==std::set<uint32_t>(parent_domain.begin(),parent_domain.end()),"incomplete dependency partition coverage");
        }
    }
    require(used_exchanges.size()==exchanges.size(),"unused Exchange");
    for(const auto &dataset:graph.rdds) if(!producers.count(dataset.id)) {
        require(dataset.source_partitions.size()==dataset.partitions.size(),"source partition coverage");
        std::set<uint32_t> ids;
        for(const auto &partition:dataset.source_partitions) {
            require(ids.insert(partition.id).second && std::find(dataset.partitions.begin(),dataset.partitions.end(),partition.id)!=dataset.partitions.end() && !partition.inputs.empty(),"invalid source partition");
            for(const auto &input:partition.inputs) {
                require(!input.producer && unsigned(!input.file.empty())+unsigned(!input.uri.empty())+unsigned(input.empty)==1,"invalid source range");
                if(input.range) require(!input.empty && input.range->begin<input.range->end && input.range->end<=uint64_t(INT64_MAX),"invalid Parquet source range");
                if(input.empty) require(partition.inputs.size()==1,"mixed empty source");
                else if(!input.uri.empty()) validate_object_uri(input.uri);
                else require(input.file.is_absolute() && input.file==input.file.lexically_normal() && !input.file.filename().empty() && input.file.string().find('\0')==std::string::npos,"invalid source file");
            }
        }
    }
    std::map<uint32_t,unsigned> colors;
    std::function<void(uint32_t,unsigned)> visit=[&](uint32_t id,unsigned depth) {
        require(depth<256 && colors[id]!=1,"cyclic/deep computation graph"); if(colors[id]==2)return;
        colors[id]=1;
        auto op=producers.find(id);
        if(op!=producers.end()) {
            // All outputs belong to the same pure Operator invocation. Required
            // sibling outputs are validated/published even if only one is consumed.
            for(const auto &dependency:op->second->inputs) visit(dependency.rdd_id,depth+1);
        }
        colors[id]=2;
    };
    for(const auto &dataset:graph.rdds) visit(dataset.id,0);
    for(const auto &op:graph.operators)for(const auto &node:op.local_plan.nodes)
        if(operator_contract(node.kind).scope==OperatorScope::Global)
            for(const auto &output:op.outputs)require(datasets.at(output.rdd_id)->partitions.size()==1,"global operator requires one complete output partition");
    struct Layout {
        uint32_t buckets=1;
        std::map<uint32_t,std::set<uint32_t>> partitions;
        bool operator==(const Layout &other) const {return buckets==other.buckets && partitions==other.partitions;}
    };
    using Origin=RDDFieldOrigin;
    const auto origins=[](const RDDOperator &op,uint32_t node,uint32_t field) {
        return rdd_field_origins(op.local_plan,node,field);
    };
    std::map<uint32_t,PartitionHashExpressions> descriptions;
    std::function<PartitionHashExpressions(uint32_t,unsigned)> describe;
    describe=[&](uint32_t id,unsigned depth)->PartitionHashExpressions {
        if(depth>=256)return {};
        const auto known=descriptions.find(id);if(known!=descriptions.end())return known->second;
        const auto generated=producers.find(id);
        if(generated==producers.end()){descriptions.emplace(id,PartitionHashExpressions{});return {};}
        const auto &op=*generated->second;std::map<uint32_t,PartitionHashExpressions> inputs;
        for(const auto &dep:op.inputs)inputs.emplace(dep.port,describe(dep.rdd_id,depth+1));
        const auto all=describe_partition_hashes(op.local_plan,inputs);
        const auto output=std::find_if(op.outputs.begin(),op.outputs.end(),[&](const auto &o){return o.rdd_id==id;});
        const auto root=std::find_if(op.local_plan.outputs.begin(),op.local_plan.outputs.end(),[&](const auto &o){return o.id==output->port;});
        return descriptions.emplace(id,all.at(root->node)).first->second;
    };
    std::map<std::pair<uint32_t,PartitionKeyFields>,std::optional<Layout>> layouts;
    std::function<std::optional<Layout>(uint32_t,const PartitionKeyFields &,unsigned)> dataset_layout;
    std::function<std::optional<Layout>(const RDDOperator &,const RDDDependency &,const PartitionKeyFields &,unsigned)> input_layout;
    input_layout=[&](const RDDOperator &op,const RDDDependency &dependency,const PartitionKeyFields &fields,unsigned depth)->std::optional<Layout> {
        if(depth>=256)return {};
        const auto &children=datasets.at(op.outputs[0].rdd_id)->partitions;
        Layout result;
        if(dependency.kind==DependencyKind::Broadcast || dependency.kind==DependencyKind::Gather) {
            if(children.size()!=1)return {};
            result.partitions[children[0]]={0};return result;
        }
        if(dependency.kind==DependencyKind::HashExchange || dependency.kind==DependencyKind::RangeExchange) {
            const auto &exchange=*exchanges.at(dependency.exchange);
            if(exchange.kind!=ExchangeKind::Hash)return {};
            bool matches=fields.size()==1 && exchange.key_field==fields[0];
            if(fields.size()>1) {
                const auto computed=describe(dependency.rdd_id,0);const auto key=computed.find(exchange.key_field);
                matches=key!=computed.end() && key->second==fields;
            }
            if(!matches)return {};
            result.buckets=exchange.buckets;
            for(auto child:children){auto buckets=rdd_parents(dependency,child,{});result.partitions[child]={buckets.begin(),buckets.end()};}
            return result;
        }
        auto parent=dataset_layout(dependency.rdd_id,fields,depth+1);if(!parent)return {};
        result.buckets=parent->buckets;
        for(auto child:children)for(auto partition:rdd_parents(dependency,child,datasets.at(dependency.rdd_id)->partitions)) {
            const auto &source=parent->partitions.at(partition);result.partitions[child].insert(source.begin(),source.end());
        }
        return result;
    };
    const auto local_layout=[&](const RDDOperator &op,uint32_t node,const PartitionKeyFields &fields,unsigned depth)->std::optional<Layout> {
        return partition_key_layout<Layout>(op.local_plan,node,fields,
            [&](uint32_t port,const PartitionKeyFields &keys,unsigned d)->std::optional<Layout>{
                const auto dep=std::find_if(op.inputs.begin(),op.inputs.end(),[&](const auto &i){return i.port==port;});
                return input_layout(op,*dep,keys,depth+d);
            });
    };
    dataset_layout=[&](uint32_t id,const PartitionKeyFields &fields,unsigned depth)->std::optional<Layout> {
        if(depth>=256)return {};
        const auto key=std::make_pair(id,fields);const auto prior=layouts.find(key);if(prior!=layouts.end())return prior->second;
        std::optional<Layout> result;const auto generated=producers.find(id);
        if(generated==producers.end()) {
            const auto &domain=datasets.at(id)->partitions;
            if(domain.size()==1){Layout single;single.partitions[domain[0]]={0};result=single;}
        } else {
            const auto &op=*generated->second;
            const auto output=std::find_if(op.outputs.begin(),op.outputs.end(),[&](const auto &o){return o.rdd_id==id;});
            const auto root=std::find_if(op.local_plan.outputs.begin(),op.local_plan.outputs.end(),[&](const auto &o){return o.id==output->port;});
            result=local_layout(op,root->node,fields,depth+1);
        }
        layouts.emplace(key,result);return result;
    };
    for(const auto &op:graph.operators)for(const auto &node:op.local_plan.nodes)if(node.kind==LocalNodeKind::InnerJoin) {
        const auto keys=equi_join_keys(*node.predicate);require(bool(keys),"distributed Join needs explicit equi-key columns");
        auto left=keys->first,right=keys->second;
        auto l=origins(op,node.children[0],left->column_id),r=origins(op,node.children[1],right->column_id);
        auto broadcast=[&](const std::vector<Origin> &source) {
            if(source.empty())return false;
            for(const auto &item:source) {
                auto dependency=std::find_if(op.inputs.begin(),op.inputs.end(),[&](const auto &d){return d.port==item.first;});
                if(dependency->kind!=DependencyKind::Broadcast)return false;
            }
            return true;
        };
        if(broadcast(l) || broadcast(r))require(!(broadcast(l) && broadcast(r)),"both Join inputs are Broadcast");
        else {
            auto ll=local_layout(op,node.children[0],{left->column_id},0),rr=local_layout(op,node.children[1],{right->column_id},0);
            require(ll && rr && *ll==*rr,"Join key distribution/layout/partition mapping mismatch");
        }
    }
    for(const auto &op:graph.operators)for(const auto &node:op.local_plan.nodes)if(node.kind==LocalNodeKind::NestedLoopJoin || node.kind==LocalNodeKind::LeftJoin || node.kind==LocalNodeKind::LeftMarkJoin || node.kind==LocalNodeKind::LeftSemiJoin || node.kind==LocalNodeKind::LeftAntiJoin){
        auto kind=[&](uint32_t port){
            auto input=std::find_if(op.inputs.begin(),op.inputs.end(),[&](const auto &d){return d.port==port;});
            require(input!=op.inputs.end(),"nested loop input port");return input->kind;
        };
        const auto keys=matching_partition_keys(node,{&std::find_if(op.local_plan.nodes.begin(),op.local_plan.nodes.end(),[&](const auto &n){return n.id==node.children[0];})->schema,
            &std::find_if(op.local_plan.nodes.begin(),op.local_plan.nodes.end(),[&](const auto &n){return n.id==node.children[1];})->schema});
        if(!keys.empty())continue; // Matching layouts are checked below, including satisfied Narrow inputs.
        const auto left=local_input_ports(op.local_plan,node.children[0]),right=local_input_ports(op.local_plan,node.children[1]);
        require(std::all_of(right.begin(),right.end(),[&](auto port){return kind(port)==DependencyKind::Broadcast;}),"nested loop requires complete right Broadcast");
        require(std::any_of(left.begin(),left.end(),[&](auto port){return kind(port)!=DependencyKind::Broadcast;}),"nested loop requires streamed coverage");
    }
    for(const auto &op:graph.operators)for(const auto &node:op.local_plan.nodes) {
        const bool matching=is_window_node(node.kind) || node.kind==LocalNodeKind::RightJoin ||
            node.kind==LocalNodeKind::FullJoin || node.kind==LocalNodeKind::RightAntiJoin ||
            node.kind==LocalNodeKind::Intersect || node.kind==LocalNodeKind::IntersectAll ||
            node.kind==LocalNodeKind::Except || node.kind==LocalNodeKind::ExceptAll ||
            node.kind==LocalNodeKind::GroupingSets || node.kind==LocalNodeKind::ScalarSubquery;
        const bool left=node.kind==LocalNodeKind::LeftJoin || node.kind==LocalNodeKind::LeftSemiJoin || node.kind==LocalNodeKind::LeftAntiJoin;
        if(!matching && !left)continue;
        std::vector<const Schema *> schemas;
        for(auto child:node.children)schemas.push_back(&std::find_if(op.local_plan.nodes.begin(),op.local_plan.nodes.end(),[&](const auto &n){return n.id==child;})->schema);
        const auto keys=matching_partition_keys(node,schemas);
        const auto ports=local_input_ports(op.local_plan,node.id);
        auto kind=[&](uint32_t port){return std::find_if(op.inputs.begin(),op.inputs.end(),[&](const auto &d){return d.port==port;})->kind;};
        if(left && std::any_of(ports.begin(),ports.end(),[&](auto port){return kind(port)==DependencyKind::Broadcast;}))continue;
        const bool complete = std::all_of(ports.begin(), ports.end(), [&](auto port) {
            const auto dep = std::find_if(op.inputs.begin(), op.inputs.end(), [&](const auto &d) { return d.port == port; });
            if (dep->kind == DependencyKind::Gather) return true;
            if (dep->kind != DependencyKind::Narrow) return false;
            const auto &parent = datasets.at(dep->rdd_id)->partitions;
            const auto &children = datasets.at(op.outputs.front().rdd_id)->partitions;
            return parent.size() == 1 && children.size() == 1 &&
                rdd_parents(*dep, children.front(), parent) == parent;
        });
        if(complete)continue;
        require(!keys.empty(),"complete matching operator lacks Gather");
        std::optional<Layout> layout;
        for(size_t side=0;side<keys.size();++side){
            auto actual=local_layout(op,node.children[side],{keys[side]->column_id},0);
            require(actual.has_value(),"matching key is not hash clustered");
            require(!layout || *layout==*actual,"matching inputs have different bucket ownership");
            layout=std::move(actual);
        }
    }
    // Validate all definitions, including unreachable ones, before pruning pure
    // unused branches during Stage construction.
}
} // namespace cspark
