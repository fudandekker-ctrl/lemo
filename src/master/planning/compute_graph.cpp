#include "cspark/master/planning.hpp"
#include <algorithm>
#include <functional>
#include <map>
#include <set>
#include <sstream>
#include <stdexcept>

namespace cspark {
namespace {
void require(bool ok,const char *message) {
    if(!ok) throw std::invalid_argument(std::string("Stage planning: ")+message);
}
bool acceptance_boundary(const DatasetOperator &op) {
    if(op.outputs.size()>1)return true;
    for(const auto &node:op.local_plan.nodes) {
        if(node.kind==LocalNodeKind::Aggregate)return true;
        if(node.predicate && expression_requires_acceptance(*node.predicate))return true;
        for(const auto &expression:node.expressions)if(expression_requires_acceptance(expression))return true;
    }
    return false;
}
bool rowwise(const DatasetOperator &op) {
    for(const auto &input:op.inputs)if(input.kind==DependencyKind::Broadcast)return false;
    for(const auto &node:op.local_plan.nodes)
        if(node.kind==LocalNodeKind::Aggregate || node.kind==LocalNodeKind::InnerJoin)return false;
    return true;
}
bool contains_node(const DatasetOperator &op,LocalNodeKind kind) {
    return std::any_of(op.local_plan.nodes.begin(),op.local_plan.nodes.end(),
        [&](const auto &node){return node.kind==kind;});
}
struct Produced {
    uint32_t stage=0,port=0;
};
struct Root {
    uint32_t dataset=0,port=0;
    const DatasetExchange *exchange=nullptr;
};
struct Fragment {
    LocalPlan plan;
    PlanTask task;
    uint32_t next_node=0;
};
class StagePlanner {
public:
    explicit StagePlanner(const DatasetGraph &graph):graph_(graph) {
        for(const auto &dataset:graph.datasets)datasets_.emplace(dataset.id,&dataset);
        for(const auto &op:graph.operators)for(const auto &output:op.outputs)producers_.emplace(output.dataset_id,&op);
        for(const auto &exchange:graph.exchanges)exchanges_.emplace(exchange.id,&exchange);
    }
    ExecutionPlan compile() {
        const auto result=materialize(graph_.result_dataset);
        ExecutionPlan plan; plan.snapshots=graph_.snapshots; plan.partition_count=1; plan.partition_rule=PartitionRule::FileRoundRobin;
        plan.result_stage=result.stage; plan.result_port=result.port;
        // Only ancestors of the selected result are work; transient discovery
        // may have built another pure branch before a semantic cut was found.
        std::set<uint32_t> needed;
        std::function<void(uint32_t)> visit=[&](uint32_t id) {
            if(!needed.insert(id).second)return;
            for(const auto &task:stages_.at(id).tasks)for(const auto &input:task.inputs)
                if(input.producer)visit(input.producer->stage_id);
        };
        visit(result.stage);
        for(const auto &entry:stages_)if(needed.count(entry.first))plan.stages.push_back(entry.second);
        validate_plan(plan); return plan;
    }
private:
    const DatasetGraph &graph_;
    std::map<uint32_t,const PartitionedDataset *> datasets_;
    std::map<uint32_t,const DatasetOperator *> producers_;
    std::map<uint32_t,const DatasetExchange *> exchanges_;
    std::map<uint32_t,PlanStage> stages_;
    std::map<uint32_t,Produced> materialized_,shuffle_stages_;
    std::set<uint32_t> cuts_;
    uint32_t next_stage_=0;
    uint32_t leaf(Fragment &fragment,std::map<std::string,uint32_t> &port_ids,const std::string &key,
        uint32_t dataset,PartitionReadKind kind,uint32_t exchange,const std::vector<PlanInput> &inputs) {
        auto found=port_ids.find(key);
        if(found==port_ids.end())found=port_ids.emplace(key,static_cast<uint32_t>(port_ids.size())).first;
        const auto port=found->second;
        require(std::none_of(fragment.plan.inputs.begin(),fragment.plan.inputs.end(),[&](const auto &p){return p.id==port;}),"duplicate fragment leaf path");
        fragment.plan.inputs.push_back({port,datasets_.at(dataset)->schema});
        PlanInputPort read{port,{},kind,exchange};
        auto actual=inputs;
        if(actual.empty())actual.push_back({{}, {}, {}, true});
        for(const auto &input:actual) {
            read.inputs.push_back(fragment.task.inputs.size()); fragment.task.inputs.push_back(input);
        }
        fragment.task.input_ports.push_back(std::move(read));
        LocalPlanNode node; node.id=fragment.next_node++; node.input_port=port; node.schema=datasets_.at(dataset)->schema;
        fragment.plan.nodes.push_back(node); return node.id;
    }
    Produced materialize(uint32_t dataset) {
        auto found=materialized_.find(dataset);if(found!=materialized_.end())return found->second;
        return build_stage(dataset,nullptr,true);
    }
    Produced shuffle(uint32_t id) {
        auto found=shuffle_stages_.find(id);if(found!=shuffle_stages_.end())return found->second;
        auto produced=build_stage(exchanges_.at(id)->dataset_id,exchanges_.at(id),false);
        shuffle_stages_.emplace(id,produced);return produced;
    }
    Produced build_stage(uint32_t dataset,const DatasetExchange *exchange,bool register_materialization) {
        const auto stage_id=next_stage_++;
        require(next_stage_<=10000,"too many Stages");
        auto &stage=stages_[stage_id]; stage.id=stage_id;stage.operation=TaskOperation::LocalPlan;
        stage.input_schema.clear();stage.output_schema.clear();
        std::vector<Root> roots{{dataset,0,exchange}};
        auto producer=producers_.find(dataset);
        const DatasetOperator *root_op=producer==producers_.end()?nullptr:producer->second;
        if(root_op)for(const auto &output:root_op->outputs)if(output.dataset_id!=dataset)
            roots.push_back({output.dataset_id,static_cast<uint32_t>(roots.size()),nullptr});
        if(register_materialization)for(const auto &root:roots)materialized_.emplace(root.dataset,Produced{stage_id,root.port});
        if(exchange)stage.exchanges.push_back({exchange->id,0,exchange->kind,exchange->buckets,exchange->key_field});
        std::map<std::string,uint32_t> port_ids;
        std::string canonical;
        // Discovery runs over every task. If one non-rowwise parent needs a
        // materialization cut, rebuild this fragment uniformly for all tasks.
        while(true) {
            const auto cuts_before=cuts_; stage.tasks.clear();stage.local_plan.reset();canonical.clear();
            for(auto partition:datasets_.at(dataset)->logical_partitions) {
                Fragment fragment;fragment.task.id=partition;
                for(const auto &root:roots) {
                    auto node=collect(root.dataset,{partition},root_op,fragment,port_ids,"root/"+std::to_string(root.port));
                    fragment.plan.outputs.push_back({root.port,node,true});
                    if(root.exchange && root.exchange->kind==ExchangeKind::Hash)
                        fragment.task.output_ports.push_back({root.port,OutputLayout::Hash,root.exchange->buckets,0,root.exchange->key_field});
                    else fragment.task.output_ports.push_back({root.port,OutputLayout::Single,1,0,0});
                }
                const auto encoded=encode_local_plan(fragment.plan);
                if(!stage.local_plan) {stage.local_plan=fragment.plan;canonical=encoded;}
                else if(cuts_before==cuts_)require(canonical==encoded,"partition-dependent fragment shape");
                stage.tasks.push_back(std::move(fragment.task));
            }
            if(cuts_before==cuts_)break;
        }
        return {stage_id,0};
    }
    uint32_t collect(uint32_t dataset,const std::vector<uint32_t> &partitions,const DatasetOperator *root_op,
        Fragment &fragment,std::map<std::string,uint32_t> &port_ids,const std::string &path) {
        const auto &definition=*datasets_.at(dataset);
        auto generator=producers_.find(dataset);
        if(generator==producers_.end()) {
            std::vector<PlanInput> inputs;
            for(auto id:partitions) {
                auto source=std::find_if(definition.source_partitions.begin(),definition.source_partitions.end(),[&](const auto &p){return p.id==id;});
                for(const auto &input:source->inputs)if(!input.empty)inputs.push_back(input);
            }
            return leaf(fragment,port_ids,path+"/source/"+std::to_string(dataset),dataset,PartitionReadKind::Source,0,inputs);
        }
        const auto &op=*generator->second;
        const bool is_root=root_op && root_op->id==op.id;
        // Keep the original aggregation task domain when AQE splits a Join.
        // Its Narrow reader can gather all replacement Join tasks before any
        // grouping/count/overflow acceptance occurs, including direct final
        // aggregation by the Join key (which has no later merge aggregate).
        const bool join_before_aggregate=root_op && contains_node(*root_op,LocalNodeKind::Aggregate) &&
            contains_node(op,LocalNodeKind::InnerJoin);
        if(!is_root && (join_before_aggregate || acceptance_boundary(op) || cuts_.count(dataset) || (partitions.size()>1 && !rowwise(op)))) {
            if(partitions.size()>1 && !rowwise(op))cuts_.insert(dataset);
            const auto produced=materialize(dataset);std::vector<PlanInput> inputs;
            for(auto partition:partitions)inputs.push_back({{},ProducerPartition{produced.stage,partition,0,produced.port}});
            return leaf(fragment,port_ids,path+"/boundary/"+std::to_string(dataset),dataset,PartitionReadKind::Narrow,0,inputs);
        }
        auto output=std::find_if(op.outputs.begin(),op.outputs.end(),[&](const auto &p){return p.dataset_id==dataset;});
        auto root=std::find_if(op.local_plan.outputs.begin(),op.local_plan.outputs.end(),[&](const auto &p){return p.id==output->port;});
        std::map<uint32_t,const LocalPlanNode *> nodes;
        for(const auto &node:op.local_plan.nodes)nodes.emplace(node.id,&node);
        std::map<uint32_t,uint32_t> translated;
        std::function<uint32_t(uint32_t)> clone=[&](uint32_t id)->uint32_t {
            auto prior=translated.find(id);if(prior!=translated.end())return prior->second;
            const auto &node=*nodes.at(id);
            if(node.kind==LocalNodeKind::Input) {
                auto dependency=std::find_if(op.inputs.begin(),op.inputs.end(),[&](const auto &d){return d.port==node.input_port;});
                const auto &parent=*datasets_.at(dependency->dataset_id);
                const auto child_path=path+"/operator/"+std::to_string(op.id)+"/input/"+std::to_string(dependency->port);
                std::set<uint32_t> selected;
                auto domain=parent.logical_partitions;
                if(dependency->kind==DependencyKind::HashExchange) {
                    domain.clear();for(uint32_t i=0;i<exchanges_.at(dependency->exchange)->buckets;++i)domain.push_back(i);
                }
                for(auto partition:partitions)for(auto p:dependency_parents(*dependency,partition,domain))selected.insert(p);
                uint32_t result;
                if(dependency->kind==DependencyKind::Narrow)
                    result=collect(parent.id,{selected.begin(),selected.end()},root_op,fragment,port_ids,child_path);
                else {
                    auto produced=shuffle(dependency->exchange);std::vector<PlanInput> inputs;
                    if(dependency->kind==DependencyKind::HashExchange) {
                        for(auto bucket:selected)for(auto producer:parent.logical_partitions)
                            inputs.push_back({{},ProducerPartition{produced.stage,producer,bucket,produced.port}});
                    } else for(auto producer:parent.logical_partitions)
                        inputs.push_back({{},ProducerPartition{produced.stage,producer,0,produced.port}});
                    const auto kind=dependency->kind==DependencyKind::HashExchange?PartitionReadKind::Shuffle:
                        dependency->kind==DependencyKind::Broadcast?PartitionReadKind::Broadcast:PartitionReadKind::Gather;
                    result=leaf(fragment,port_ids,child_path+"/exchange/"+std::to_string(dependency->exchange),parent.id,kind,dependency->exchange,inputs);
                }
                translated.emplace(id,result);return result;
            }
            auto copy=node;
            copy.children.clear();for(auto child:node.children)copy.children.push_back(clone(child));
            copy.id=fragment.next_node++;copy.input_port=0;
            fragment.plan.nodes.push_back(copy);translated.emplace(id,copy.id);return copy.id;
        };
        return clone(root->node);
    }
};
}
ExecutionPlan compile_typed_dataset_graph(const DatasetGraph &graph) {
    validate_dataset_graph(graph);auto plan=StagePlanner(graph).compile();plan.strategy_reason=graph.strategy_reason;return plan;
}
} // namespace cspark
