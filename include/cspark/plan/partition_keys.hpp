#pragma once
#include "cspark/protocol/local_plan.hpp"
#include <algorithm>
#include <functional>
#include <map>
#include <optional>

namespace cspark {
using PartitionKeyFields = std::vector<uint32_t>;
using PartitionHashExpressions = std::map<uint32_t, PartitionKeyFields>;
inline bool partition_set_node(LocalNodeKind kind) {
    return kind==LocalNodeKind::Intersect || kind==LocalNodeKind::IntersectAll ||
        kind==LocalNodeKind::Except || kind==LocalNodeKind::ExceptAll;
}
// Value lineage only: field -> fixed PartitionHash(column tuple), expressed in
// that node's output coordinates. No distribution or implementation is chosen.
inline std::map<uint32_t,PartitionHashExpressions> describe_partition_hashes(const LocalPlan &plan,
    const std::map<uint32_t,PartitionHashExpressions> &inputs) {
    std::map<uint32_t,const LocalPlanNode *> nodes;
    std::map<uint32_t,PartitionHashExpressions> result;
    for(const auto &node:plan.nodes)nodes.emplace(node.id,&node);
    for(auto id:validate_local_plan(plan)) {
        const auto &node=*nodes.at(id);auto &out=result[id];
        if(node.kind==LocalNodeKind::Input) {
            const auto found=inputs.find(node.input_port);if(found!=inputs.end())out=found->second;
        } else if(node.kind==LocalNodeKind::Filter || partition_set_node(node.kind))out=result.at(node.children[0]);
        else if(node.kind==LocalNodeKind::Project) {
            std::map<uint32_t,uint32_t> aliases;
            for(size_t i=0;i<node.expressions.size();++i) {
                const auto &e=node.expressions[i];
                if(e->kind==ExpressionKind::Column && e->relation_id==0 && e->nullable==node.schema[i].nullable)
                    aliases.emplace(e->column_id,node.schema[i].id);
            }
            for(size_t i=0;i<node.expressions.size();++i) {
                const auto &e=node.expressions[i];PartitionKeyFields keys;
                if(e->kind==ExpressionKind::Column && e->relation_id==0) {
                    const auto &parent=result.at(node.children[0]);const auto found=parent.find(e->column_id);
                    if(found!=parent.end())keys=found->second;
                } else if(e->kind==ExpressionKind::Scalar && e->name=="__cspark_partition_hash" && e->children.size()>1) {
                    for(const auto &arg:e->children) {
                        if(arg->kind!=ExpressionKind::Column || arg->relation_id!=0){keys.clear();break;}
                        keys.push_back(arg->column_id);
                    }
                }
                if(keys.size()<2)continue;
                bool represented=true;
                for(auto &key:keys){const auto found=aliases.find(key);if(found==aliases.end()){represented=false;break;}key=found->second;}
                if(represented)out.emplace(node.schema[i].id,std::move(keys));
            }
        }
    }
    return result;
}
// Prove ownership using caller-supplied concrete input layouts. A tuple query
// means Hash(PartitionHash(tuple)); it never means Hash(one tuple member).
// Callers validate all matching inputs separately; set output values come from
// the preserved left side. Unknown transformations conservatively return none.
template<class Layout,class InputLayout>
std::optional<Layout> partition_key_layout(const LocalPlan &plan,uint32_t id,
    const PartitionKeyFields &fields,const InputLayout &input,unsigned depth=0) {
    if(depth>=256 || fields.empty())return {};
    const auto found=std::find_if(plan.nodes.begin(),plan.nodes.end(),[&](const auto &n){return n.id==id;});
    if(found==plan.nodes.end())return {};
    const auto &node=*found;
    if(node.kind==LocalNodeKind::Input)return input(node.input_port,fields,depth+1);
    if(node.kind==LocalNodeKind::Filter || node.kind==LocalNodeKind::Sort || node.kind==LocalNodeKind::PartitionSort ||
        node.kind==LocalNodeKind::Limit || node.kind==LocalNodeKind::LocalTopK || is_window_node(node.kind) || partition_set_node(node.kind))
        return partition_key_layout<Layout>(plan,node.children[0],fields,input,depth+1);
    if(node.kind==LocalNodeKind::UnionAll) {
        std::optional<Layout> result;
        for(auto child:node.children) {
            auto actual=partition_key_layout<Layout>(plan,child,fields,input,depth+1);
            if(!actual || (result && !(*result==*actual)))return {};
            result=std::move(actual);
        }
        return result;
    }
    PartitionKeyFields mapped;std::optional<uint32_t> side;
    for(auto field:fields) {
        const auto f=std::find_if(node.schema.begin(),node.schema.end(),[&](const auto &f){return f.id==field;});
        if(f==node.schema.end() || size_t(f-node.schema.begin())>=node.expressions.size())return {};
        const auto &e=node.expressions[size_t(f-node.schema.begin())];
        if(fields.size()==1 && node.kind==LocalNodeKind::Project && e->kind==ExpressionKind::Scalar &&
            e->name=="__cspark_partition_hash" && e->children.size()>1) {
            for(const auto &arg:e->children) {
                if(arg->kind!=ExpressionKind::Column || arg->relation_id!=0)return {};
                mapped.push_back(arg->column_id);
            }
            return partition_key_layout<Layout>(plan,node.children[0],mapped,input,depth+1);
        }
        if(e->kind!=ExpressionKind::Column || (side && *side!=e->relation_id))return {};
        if(node.kind==LocalNodeKind::FullJoin || (node.kind==LocalNodeKind::LeftJoin && e->relation_id==1) ||
            (node.kind==LocalNodeKind::RightJoin && e->relation_id==0))return {};
        side=e->relation_id;mapped.push_back(e->column_id);
    }
    if(!side || *side>=node.children.size())return {};
    return partition_key_layout<Layout>(plan,node.children[*side],mapped,input,depth+1);
}
} // namespace cspark
