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
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
namespace {
AliasIdentifier multipart_alias(const std::vector<std::string>&parts){if(parts.empty())throw std::invalid_argument("SubqueryAlias requires a nonempty multipart identifier");return AliasIdentifier(parts.back(),{parts.begin(),parts.end()-1});}
}
SubqueryAlias::GCArgs SubqueryAlias::prepare(PlanningOwnerAccess &access, AliasIdentifier identifier, Ptr child, AliasProjectionOptions options) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    return {std::move(origin), std::move(children), {std::move(identifier.name), std::move(identifier.qualifier)}, options};
}
SubqueryAlias::GCArgs SubqueryAlias::prepare(PlanningOwnerAccess &access, std::vector<std::string> parts, Ptr child, AliasProjectionOptions options) {
    return prepare(access, multipart_alias(parts), std::move(child), options);
}
SubqueryAlias::SubqueryAlias(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : OrderPreservingUnaryNode(access, std::move(args.origin), std::move(args.children), args.options), fields_(std::move(args.fields)) {}
LogicalPlan::Attributes SubqueryAlias::output()const{
    auto qualifier=fields_.get<1>();qualifier.push_back(alias());Attributes result;for(const auto&a:child()->output())result.push_back(a->with_qualifier(qualifier));return result;
}
LogicalPlan::Attributes SubqueryAlias::metadata_output()const{
    if(!dynamic_cast<const LeafNode*>(&*child())&&!dynamic_cast<const SubqueryAlias*>(&*child()))return {};
    auto qualifier=fields_.get<1>();qualifier.push_back(alias());Attributes result;
    for(const auto&a:child()->metadata_output())if(!MetadataColumnHelper(a).qualified_access_only())result.push_back(a->with_qualifier(qualifier));return result;
}
LogicalPlan::Ptr SubqueryAlias::copy_with_expressions(Expressions e)const{if(!e.empty())throw std::invalid_argument("SubqueryAlias has no expressions");auto access=CurrentAccess::get();return NodeFactory<SubqueryAlias>::make(access, identifier(),child(),alias_projection_options());}
LogicalPlan::Ptr SubqueryAlias::copy_with_children(Children children)const{auto options=alias_projection_options();if(children.at(0)!=child())options.empty_to_null_ordering_compatible=false;auto access=CurrentAccess::get();return NodeFactory<SubqueryAlias>::make(access, identifier(),children.at(0),options);}
AnyTreeNode::JsonFields SubqueryAlias::json_fields()const{std::string qualifier="[";for(size_t i=0;i<fields_.get<1>().size();++i){if(i)qualifier+=',';qualifier+=quote_json(fields_.get<1>()[i]);}return {{"name",quote_json(alias())},{"qualifier",qualifier+']'},{"child",child()->to_json()}};}
} // namespace cspark::catalyst
