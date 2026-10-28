#include "cspark/master/planning.hpp"
#include "fragment_boundaries.hpp"
#include "exchange_reuse.hpp"
#include <algorithm>
#include <functional>
#include <regex>
#include <map>
#include <set>
#include <sstream>
#include <stdexcept>

namespace cspark {
namespace {
void require(bool ok,const char *message) {
    if(!ok) throw std::invalid_argument(std::string("Stage planning: ")+message);
}
struct Produced {
    uint32_t stage=0,port=0;
};
struct Root {
    uint32_t dataset=0,port=0;
    const RDDExchange *exchange=nullptr;
};
struct Fragment {
    LocalPlan plan;
    PlanTask task;
    uint32_t next_node=0;
    std::set<std::pair<uint32_t,uint32_t>> boundaries;
    std::map<std::pair<uint32_t,uint32_t>,std::pair<uint32_t,uint32_t>> exchange_aliases;
};
class StagePlanner {
public:
    explicit StagePlanner(const RDDGraph &graph, std::vector<planning_detail::FragmentBoundary> *boundaries=nullptr):graph_(graph),boundaries_(boundaries),exchange_representatives_(prepare_exchange_reuse(graph)) {
        for(const auto &dataset:graph.rdds)datasets_.emplace(dataset.id,&dataset);
        for(const auto &op:graph.operators)for(const auto &output:op.outputs)producers_.emplace(output.rdd_id,&op);
        for(const auto &exchange:graph.exchanges)exchanges_.emplace(exchange.id,&exchange);
    }
    ExecutionPlan compile() {
        const auto result=materialize(graph_.result_rdd);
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
        if(boundaries_) boundaries_->erase(std::remove_if(boundaries_->begin(),boundaries_->end(),
            [&](const auto &b){return !needed.count(b.stage);}),boundaries_->end());
        validate_plan(plan); return plan;
    }
private:
    const RDDGraph &graph_;
    std::vector<planning_detail::FragmentBoundary> *boundaries_;
    std::map<uint32_t,const RDD *> datasets_;
    std::map<uint32_t,const RDDOperator *> producers_;
    std::map<uint32_t,const RDDExchange *> exchanges_;
    std::map<uint32_t,PlanStage> stages_;
    std::map<uint32_t,Produced> materialized_,shuffle_stages_;
    std::map<uint32_t,uint32_t> exchange_representatives_;
    uint32_t next_stage_=0;
    std::map<std::string,uint32_t> read_groups_;
    uint32_t leaf(Fragment &fragment,std::map<std::string,uint32_t> &port_ids,const std::string &key,
        uint32_t dataset,PartitionReadKind kind,uint32_t exchange,const std::vector<PlanInput> &inputs) {
        auto found=port_ids.find(key);
        if(found==port_ids.end())found=port_ids.emplace(key,static_cast<uint32_t>(port_ids.size())).first;
        const auto port=found->second;
        require(std::none_of(fragment.plan.inputs.begin(),fragment.plan.inputs.end(),[&](const auto &p){return p.id==port;}),"duplicate fragment leaf path");
        for(const auto &field:datasets_.at(dataset)->schema)if(field.type.kind==TypeKind::SmallInt)fragment.plan.version=std::max<uint32_t>(fragment.plan.version,21);
        for(const auto &field:datasets_.at(dataset)->schema)if(field.type.kind==TypeKind::Float)fragment.plan.version=std::max<uint32_t>(fragment.plan.version,22);
        for(const auto &field:datasets_.at(dataset)->schema)if(field.type.kind==TypeKind::Uuid)fragment.plan.version=std::max<uint32_t>(fragment.plan.version,40);
        for(const auto &field:datasets_.at(dataset)->schema)if(field.type.kind==TypeKind::Blob)fragment.plan.version=std::max<uint32_t>(fragment.plan.version,41);
        for(const auto &field:datasets_.at(dataset)->schema)if(field.type.kind==TypeKind::Timestamp)fragment.plan.version=std::max<uint32_t>(fragment.plan.version,42);
        for(const auto &field:datasets_.at(dataset)->schema)if(field.type.kind==TypeKind::Time)fragment.plan.version=std::max<uint32_t>(fragment.plan.version,43);
        for(const auto &field:datasets_.at(dataset)->schema)if(field.type.kind==TypeKind::TinyInt)fragment.plan.version=std::max<uint32_t>(fragment.plan.version,44);
        for(const auto &field:datasets_.at(dataset)->schema)if(field.type.kind==TypeKind::UTinyInt)fragment.plan.version=std::max<uint32_t>(fragment.plan.version,44);
        for(const auto &field:datasets_.at(dataset)->schema)if(field.type.kind==TypeKind::USmallInt)fragment.plan.version=std::max<uint32_t>(fragment.plan.version,44);
        for(const auto &field:datasets_.at(dataset)->schema)if(field.type.kind==TypeKind::UInteger)fragment.plan.version=std::max<uint32_t>(fragment.plan.version,44);
        for(const auto &field:datasets_.at(dataset)->schema)if(field.type.kind==TypeKind::UBigInt)fragment.plan.version=std::max<uint32_t>(fragment.plan.version,44);
        for(const auto &field:datasets_.at(dataset)->schema)if(field.type.kind==TypeKind::TimestampTz)fragment.plan.version=std::max<uint32_t>(fragment.plan.version,43);
        fragment.plan.inputs.push_back({port,datasets_.at(dataset)->schema});
        PlanInputPort read{port,{},kind,exchange};
        if(kind!=PartitionReadKind::Source) {
            const auto logical=std::regex_replace(key,std::regex("/partition/[0-9]+"),"");
            read.read_group=read_groups_.emplace(logical,static_cast<uint32_t>(read_groups_.size())).first->second;
        }
        auto actual=inputs;
        if(actual.empty())actual.push_back({{}, {}, {}, true});
        for(const auto &input:actual) {
            read.inputs.push_back(fragment.task.inputs.size()); fragment.task.inputs.push_back(input);
        }
        fragment.task.input_ports.push_back(std::move(read));
        LocalPlanNode node; node.id=fragment.next_node++; node.input_port=port; node.schema=datasets_.at(dataset)->schema;
        fragment.plan.nodes.push_back(node);
        if(boundaries_)fragment.boundaries.emplace(dataset,node.id);
        return node.id;
    }
    bool shared(uint32_t dataset) const {
        if(datasets_.at(dataset)->shared_materialization)return true;
        const auto producer=producers_.find(dataset);
        if(producer==producers_.end())return false;
        return std::any_of(producer->second->outputs.begin(),producer->second->outputs.end(),
            [&](const auto &output){return datasets_.at(output.rdd_id)->shared_materialization;});
    }
    Produced materialize(uint32_t dataset) {
        auto found=materialized_.find(dataset);if(found!=materialized_.end())return found->second;
        return build_stage(dataset,nullptr,true);
    }
    Produced shuffle(uint32_t id) {
        auto found=shuffle_stages_.find(id);if(found!=shuffle_stages_.end())return found->second;
        const auto representative=exchange_representatives_.at(id);
        if (representative != id) {
            const auto produced=shuffle(representative);
            shuffle_stages_.emplace(id,produced);
            return produced;
        }
        auto produced=build_stage(exchanges_.at(id)->rdd_id,exchanges_.at(id),false);
        shuffle_stages_.emplace(id,produced);
        return produced;
    }
    Produced build_stage(uint32_t dataset,const RDDExchange *exchange,bool register_materialization) {
        const auto stage_id=next_stage_++;
        require(next_stage_<=10000,"too many Stages");
        auto &stage=stages_[stage_id]; stage.id=stage_id;stage.operation=TaskOperation::LocalPlan;
        std::vector<Root> roots{{dataset,0,exchange}};
        auto producer=producers_.find(dataset);
        const RDDOperator *root_op=producer==producers_.end()?nullptr:producer->second;
        if(root_op && !(exchange && shared(dataset)))for(const auto &output:root_op->outputs)if(output.rdd_id!=dataset)
            roots.push_back({output.rdd_id,static_cast<uint32_t>(roots.size()),nullptr});
        if(register_materialization)for(const auto &root:roots)materialized_.emplace(root.dataset,Produced{stage_id,root.port});
        if(exchange)stage.exchanges.push_back({exchange->id,0,exchange->kind,exchange->buckets,exchange->key_field});
        std::map<std::string,uint32_t> port_ids;
        auto prior_groups=std::move(read_groups_);read_groups_.clear();
        std::string canonical;
        for(auto partition:datasets_.at(dataset)->partitions) {
            Fragment fragment;fragment.task.id=partition;
            for(const auto &root:roots) {
                auto node=collect(root.dataset,{partition},root_op,fragment,port_ids,"root/"+std::to_string(root.port),
                    register_materialization?std::optional<uint32_t>(root.dataset):std::nullopt);
                fragment.plan.outputs.push_back({root.port,node,true});
                if(root.exchange && partitioned_exchange(root.exchange->kind))
                    fragment.task.output_ports.push_back({root.port,root.exchange->kind==ExchangeKind::Range?OutputLayout::Range:OutputLayout::Hash,root.exchange->buckets,0,root.exchange->key_field});
                else fragment.task.output_ports.push_back({root.port,OutputLayout::Single,1,0,0});
            }
            const auto encoded=encode_local_plan(fragment.plan);
            if(!stage.local_plan) {stage.local_plan=fragment.plan;canonical=encoded;}
            else if(canonical!=encoded)fragment.task.local_plan=fragment.plan;
            if(boundaries_)for(const auto &b:fragment.boundaries) {
                planning_detail::FragmentBoundary boundary{b.first,stage_id,partition,b.second};
                const auto alias=fragment.exchange_aliases.find(b);
                if(alias!=fragment.exchange_aliases.end())boundary.reused_exchange=alias->second;
                boundaries_->push_back(std::move(boundary));
            }
            stage.tasks.push_back(std::move(fragment.task));
        }
        std::map<uint32_t,std::set<uint32_t>> aliases;
        for(const auto &task:stage.tasks)for(const auto &port:task.input_ports)
            if(port.read_group)aliases[*port.read_group].insert(port.port);
        for(auto &task:stage.tasks)for(auto &port:task.input_ports)
            if(port.read_group && aliases.at(*port.read_group).size()==1)port.read_group.reset();
        read_groups_=std::move(prior_groups);
        return {stage_id,0};
    }
    uint32_t collect(uint32_t dataset,const std::vector<uint32_t> &partitions,const RDDOperator *root_op,
        Fragment &fragment,std::map<std::string,uint32_t> &port_ids,const std::string &path,std::optional<uint32_t> materialization_root) {
        const auto node=collect_node(dataset,partitions,root_op,fragment,port_ids,path,materialization_root);
        if(boundaries_)fragment.boundaries.emplace(dataset,node);
        return node;
    }
    uint32_t collect_node(uint32_t dataset,const std::vector<uint32_t> &partitions,const RDDOperator *root_op,
        Fragment &fragment,std::map<std::string,uint32_t> &port_ids,const std::string &path,std::optional<uint32_t> materialization_root) {
        const auto &definition=*datasets_.at(dataset);
        if(partitions.empty())return leaf(fragment,port_ids,path+"/empty/"+std::to_string(dataset),dataset,PartitionReadKind::Source,0,{});
        // A shared complete relation is independent of consumer layout. Even
        // an Exchange rooted at this exact operator must read its neutral output
        // rather than recomputing it. Only its own materialization may fuse it.
        if(shared(dataset) && materialization_root!=dataset) {
            const auto produced=materialize(dataset);std::vector<PlanInput> inputs;
            for(auto partition:partitions)inputs.push_back({{},ProducerPartition{produced.stage,partition,0,produced.port}});
            return leaf(fragment,port_ids,path+"/shared/"+std::to_string(dataset),dataset,PartitionReadKind::Narrow,0,inputs);
        }
        auto generator=producers_.find(dataset);
        // A source-less leaf has its own single partition. Publish it before
        // another operator consumes it, so joins retain real typed read ports
        // and cannot clone a global leaf into every consumer partition.
        if(generator!=producers_.end() && generator->second!=root_op && generator->second->inputs.empty()) {
            const auto produced=materialize(dataset);std::vector<PlanInput> inputs;
            for(auto partition:partitions)inputs.push_back({{},ProducerPartition{produced.stage,partition,0,produced.port}});
            return leaf(fragment,port_ids,path+"/source-less/"+std::to_string(dataset),dataset,PartitionReadKind::Narrow,0,inputs);
        }
        if(generator==producers_.end()) {
            std::vector<PlanInput> inputs;
            for(auto id:partitions) {
                auto source=std::find_if(definition.source_partitions.begin(),definition.source_partitions.end(),[&](const auto &p){return p.id==id;});
                for(const auto &input:source->inputs)if(!input.empty)inputs.push_back(input);
            }
            return leaf(fragment,port_ids,path+"/source/"+std::to_string(dataset),dataset,PartitionReadKind::Source,0,inputs);
        }
        // A UNION consumer may have several tasks although this ancestor has
        // a complete one-partition computation. Gather satisfaction can replace
        // the dependency with Narrow, so retain keyed single-domain boundaries
        // as well as explicit global operators/Gather consumers. This does not
        // infer a source layout from its file count or suppress any Exchange.
        const auto &producer=*generator->second;
        const bool global=std::any_of(producer.local_plan.nodes.begin(),producer.local_plan.nodes.end(),
            [](const auto &node){return operator_contract(node.kind).scope==OperatorScope::Global;}) ||
            std::any_of(producer.inputs.begin(),producer.inputs.end(),[](const auto &input){return input.kind==DependencyKind::Gather;}) ||
            (definition.partitions.size()==1 && std::any_of(producer.local_plan.nodes.begin(),producer.local_plan.nodes.end(),
                [](const auto &node){return operator_contract(node.kind).scope==OperatorScope::Keyed;}));
        if(global && root_op && generator->second!=root_op &&
           datasets_.at(root_op->outputs.front().rdd_id)->partitions.size()!=1) {
            auto produced=materialize(dataset);std::vector<PlanInput> inputs;
            for(auto partition:partitions)inputs.push_back({{},ProducerPartition{produced.stage,partition,0,produced.port}});
            return leaf(fragment,port_ids,path+"/global/"+std::to_string(dataset),dataset,PartitionReadKind::Narrow,0,inputs);
        }
        // A Narrow mapping combines complete parent partition computations,
        // not their raw inputs. Execute each partition before bag-union, so
        // partition-scoped state remains correct without another Stage.
        if(partitions.size()>1) {
            LocalPlanNode united;united.kind=LocalNodeKind::UnionAll;united.schema=definition.schema;
            for(auto partition:partitions)
                united.children.push_back(collect(dataset,{partition},root_op,fragment,port_ids,path+"/partition/"+std::to_string(united.children.size()),materialization_root));
            united.id=fragment.next_node++;fragment.plan.nodes.push_back(united);return united.id;
        }
        const auto &op=*generator->second;
        auto output=std::find_if(op.outputs.begin(),op.outputs.end(),[&](const auto &p){return p.rdd_id==dataset;});
        auto root=std::find_if(op.local_plan.outputs.begin(),op.local_plan.outputs.end(),[&](const auto &p){return p.id==output->port;});
        std::map<uint32_t,const LocalPlanNode *> nodes;
        fragment.plan.version=std::max(fragment.plan.version,op.local_plan.version);
        for(const auto &node:op.local_plan.nodes)nodes.emplace(node.id,&node);
        std::map<uint32_t,uint32_t> translated;
        // Clone in the same child-first order without consuming a native
        // stack frame for every node in a fused local fragment.
        std::vector<std::pair<uint32_t,bool>> pending{{root->node,false}};
        while(!pending.empty()) {
            const auto current=pending.back();pending.pop_back();const auto id=current.first;
            if(translated.count(id))continue;
            const auto &node=*nodes.at(id);
            if(node.kind!=LocalNodeKind::Input && !current.second) {
                pending.emplace_back(id,true);
                for(auto child=node.children.rbegin();child!=node.children.rend();++child)
                    if(!translated.count(*child))pending.emplace_back(*child,false);
                continue;
            }
            if(node.kind==LocalNodeKind::Input) {
                auto dependency=std::find_if(op.inputs.begin(),op.inputs.end(),[&](const auto &d){return d.port==node.input_port;});
                const auto &parent=*datasets_.at(dependency->rdd_id);
                const auto child_path=path+"/operator/"+std::to_string(op.id)+"/input/"+std::to_string(dependency->port);
                std::set<uint32_t> selected;
                auto domain=parent.partitions;
                if((dependency->kind==DependencyKind::HashExchange || dependency->kind==DependencyKind::RangeExchange)) {
                    domain.clear();for(uint32_t i=0;i<exchanges_.at(dependency->exchange)->buckets;++i)domain.push_back(i);
                }
                for(auto partition:partitions)for(auto p:rdd_parents(*dependency,partition,domain))selected.insert(p);
                uint32_t result;
                if(dependency->kind==DependencyKind::Narrow)
                    result=collect(parent.id,{selected.begin(),selected.end()},root_op,fragment,port_ids,child_path,materialization_root);
                else {
                    auto produced=shuffle(dependency->exchange);std::vector<PlanInput> inputs;
                    const auto representative=exchange_representatives_.at(dependency->exchange);
                    const auto &actual=*exchanges_.at(representative);
                    if((dependency->kind==DependencyKind::HashExchange || dependency->kind==DependencyKind::RangeExchange)) {
                        const auto requested=exchanges_.at(dependency->exchange)->buckets;
                        for(auto bucket:selected)for(uint32_t physical=bucket;physical<actual.buckets;physical+=requested)
                            for(auto producer:datasets_.at(actual.rdd_id)->partitions)
                                inputs.push_back({{},ProducerPartition{produced.stage,producer,physical,produced.port}});
                    } else for(auto producer:datasets_.at(actual.rdd_id)->partitions)
                        inputs.push_back({{},ProducerPartition{produced.stage,producer,0,produced.port}});
                    const auto kind=(dependency->kind==DependencyKind::HashExchange || dependency->kind==DependencyKind::RangeExchange)?PartitionReadKind::Shuffle:
                        dependency->kind==DependencyKind::Broadcast?PartitionReadKind::Broadcast:PartitionReadKind::Gather;
                    const auto canonical=exchanges_.at(representative)->rdd_id;
                    const bool alias=datasets_.at(canonical)->schema!=parent.schema;
                    result=leaf(fragment,port_ids,child_path+"/exchange/"+std::to_string(dependency->exchange),alias?canonical:parent.id,kind,representative,inputs);
                    if(!alias && representative!=dependency->exchange && boundaries_)
                        fragment.exchange_aliases.emplace(std::make_pair(parent.id,result),std::make_pair(dependency->exchange,representative));
                    if(alias) {
                        // ReusedExchangeExec-style output mapping in this same
                        // task: restore the requested attributes, never a Stage.
                        LocalPlanNode project;project.id=fragment.next_node++;project.kind=LocalNodeKind::Project;
                        project.children={result};project.schema=parent.schema;
                        for(const auto &field:datasets_.at(canonical)->schema)
                            project.expressions.push_back(std::make_shared<const BoundExpression>(BoundExpression{
                                ExpressionKind::Column,field.type,field.nullable,0,field.id,{},field.name,0,{}}));
                        result=project.id;fragment.plan.nodes.push_back(std::move(project));
                        if(boundaries_) {
                            fragment.boundaries.emplace(parent.id,result);
                            fragment.exchange_aliases.emplace(std::make_pair(parent.id,result),std::make_pair(dependency->exchange,representative));
                        }
                    }
                }
                translated.emplace(id,result);continue;
            }
            auto copy=node;
            copy.children.clear();for(auto child:node.children)copy.children.push_back(translated.at(child));
            copy.id=fragment.next_node++;copy.input_port=0;
            fragment.plan.nodes.push_back(copy);translated.emplace(id,copy.id);
        }
        return translated.at(root->node);
    }
};
}
ExecutionPlan compile_rdd_graph(const RDDGraph &graph) {
    validate_rdd_graph(graph);auto plan=StagePlanner(graph).compile();plan.strategy_reason=graph.strategy_reason;return plan;
}
planning_detail::FragmentCompilation planning_detail::compile_rdd_boundaries(const RDDGraph &graph) {
    validate_rdd_graph(graph);
    FragmentCompilation result;
    result.plan=StagePlanner(graph,&result.boundaries).compile();
    result.plan.strategy_reason=graph.strategy_reason;
    return result;
}
} // namespace cspark
