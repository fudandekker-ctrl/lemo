/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "cspark/catalyst/optimizer/combine_concats.hpp"
namespace cspark::catalyst {
namespace {
bool has_nested(const Concat &concat){for(const auto &child:concat.children()){if(dynamic_cast<const Concat *>(child.get()))return true;if(const auto *cast=dynamic_cast<const Cast *>(child.get()))if(cast->data_type().id()==duckdb::LogicalTypeId::VARCHAR&&dynamic_cast<const Concat *>(cast->child().get()))return true;}return false;}
}
LogicalPlan::Ptr CombineConcats::apply(const Ptr &plan)const{
    if(!plan)throw std::invalid_argument("null CombineConcats plan");
    return plan->transform_all_expressions_with_pruning([](const TreePatternBits &bits){return bits.contains_pattern(TreePattern::CONCAT);},rule_id(),[&](const Expression::Ptr &expression)->std::optional<Expression::Ptr>{
        const auto *root=dynamic_cast<const Concat *>(expression.get());if(!root||!has_nested(*root)||!root->binding_matches_input())return {};
        if(!bindings_.can_flatten)throw std::logic_error("Concat flatten qualification service is not configured");
        Expression::Children stack{expression},flattened;bool changed=false;
        while(!stack.empty()){
            auto current=stack.back();stack.pop_back();
            if(const auto *nested=dynamic_cast<const Concat *>(current.get())){
                if(nested==root||(nested->binding_matches_input()&&bindings_.can_flatten(*root,*nested))){
                    changed|=nested!=root;for(auto it=nested->children().rbegin();it!=nested->children().rend();++it)stack.push_back(*it);continue;
                }
            }
            if(const auto *cast=dynamic_cast<const Cast *>(current.get()))if(cast->data_type().id()==duckdb::LogicalTypeId::VARCHAR)
                if(const auto *nested=dynamic_cast<const Concat *>(cast->child().get())){
                    if(!bindings_.can_distribute_cast)throw std::logic_error("Concat cast qualification service is not configured");
                    if(nested->binding_matches_input()&&bindings_.can_distribute_cast(*root,*cast,*nested)){
                        changed=true;for(auto it=nested->children().rbegin();it!=nested->children().rend();++it){auto converted=std::dynamic_pointer_cast<const Cast>(cast->with_new_children({*it}));if(!converted->binding_matches_input())throw std::logic_error("Concat cast distribution invalidated native binding");stack.push_back(converted);}continue;
                    }
                }
            flattened.push_back(std::move(current));
        }
        if(!changed)return {};
        if(!bindings_.bind_concat)throw std::logic_error("Concat native rebind service is not configured");
        auto result=bindings_.bind_concat(*root,flattened);
        if(!result||result->children()!=flattened||!result->binding_matches_input()||result->function()->kind()!=root->function()->kind()||!result->data_type().EqualsIncludingCollation(root->data_type())||!same_type_annotations(result->type_annotations(),root->type_annotations()))throw std::logic_error("Concat native binder changed the output contract");
        return result;
    });
}
} // namespace cspark::catalyst
