#include "../../legacy_planning_api.hpp"
#include "window_semantics.hpp"
#include <algorithm>
#include <stdexcept>
namespace cspark {
BoundPlan lower_bound_window_semantics(const BoundPlan &plan){
    if(!plan.graph || plan.format_version!=7)return plan;
    auto result=plan;auto &graph=result.graph->operators;uint64_t next=1;
    for(const auto &n:graph.nodes)next=std::max(next,uint64_t(n.id)+1);
    const auto original=graph.nodes;
    for(const auto &node:original){
        if(node.kind!=LocalNodeKind::WindowAggregate || !node.aggregates.empty() || !node.window_offsets.empty() || !node.window_values.empty() || node.window_rankings.empty())continue;
        if(node.children.size()!=1 || node.schema.size()<node.window_rankings.size())throw std::invalid_argument("ranking window shape");
        const auto prefix=node.schema.size()-node.window_rankings.size();uint32_t input=node.children[0];
        for(size_t i=0;i<node.window_rankings.size();++i){
            LocalPlanNode ranking;ranking.kind=node.window_rankings[i];ranking.children={input};ranking.schema.assign(node.schema.begin(),node.schema.begin()+prefix+i+1);ranking.expressions=node.expressions;ranking.sort_keys=node.sort_keys;
            if(i+1==node.window_rankings.size()){ranking.id=node.id;auto owner=std::find_if(graph.nodes.begin(),graph.nodes.end(),[&](const auto &n){return n.id==node.id;});*owner=std::move(ranking);}
            else{if(next>UINT32_MAX || graph.nodes.size()>=10000)throw std::invalid_argument("ranking window node budget");ranking.id=uint32_t(next++);input=ranking.id;graph.nodes.push_back(std::move(ranking));}
        }
    }
    validate_bound_plan(result);return result;
}
}
