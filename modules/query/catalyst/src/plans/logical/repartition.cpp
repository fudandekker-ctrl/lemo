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
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include <limits>
namespace lemo::catalyst {
namespace {
void require(bool v,const char *message) {if (!v) throw std::invalid_argument(message);}
template<class T>std::string optional_string(const std::optional<T> &value) {return value?std::to_string(*value):"null";}
std::string expression_string(const Expression::Children &values,int32_t fields) {std::string result="[";for (size_t i=0;i<std::min(lemo::catalyst::diagnostic_field_count(fields),values.size());++i) {if (i) result+=", ";result+=values[i]->simple_string(fields);}return result+']';}
std::string expression_json(const Expression::Children &values) {std::string result="[";for (const auto &e:values) {if (result.size()>1) result+=',';result+=e->to_json();}return result+']';}
AnyTreeNode::JsonFields partition_json(const HasPartitionExpressions &p,const LogicalPlan &child) {return {{"partitionExpressions",expression_json(p.partition_expressions())},{"optNumPartitions",optional_string(p.opt_num_partitions())},{"optAdvisoryPartitionSize",optional_string(p.opt_advisory_partition_size())},{"child",child.to_json()}};}
std::string partition_args(const HasPartitionExpressions &p,int32_t fields) {return expression_string(p.partition_expressions(),fields)+", "+optional_string(p.opt_num_partitions())+", "+optional_string(p.opt_advisory_partition_size());}
}
Repartition::GCArgs Repartition::prepare(PlanningOwnerAccess &access,int32_t count,bool shuffle,Ptr child) {
    Children raw{std::move(child)};auto origin=capture_origin();
    auto children=UnaryLike<LogicalPlan>::prepare_children(access,std::move(raw));
    require(count>0,"Number of partitions must be positive");
    return {std::move(origin),std::move(children),{count,shuffle}};
}
Repartition::Repartition(PlanningOwnerAccess &access,GCArgs &&args) noexcept
    :RepartitionOperation(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
PartitioningPtr Repartition::partitioning() const {require(shuffle(),"Partitioning can only be used in shuffle");if (num_partitions()==1) return SinglePartition::instance();return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<RoundRobinPartitioning>::make(planning_access,num_partitions()); }();}
LogicalPlan::Ptr Repartition::copy_with_expressions(Expressions expressions) const {require(expressions.empty(),"Repartition has no expressions");return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Repartition>::make(planning_access,num_partitions(),shuffle(),child()); }();}
bool Repartition::same_parameters(const LogicalPlan &p) const {const auto &r=static_cast<const Repartition &>(p);return num_partitions()==r.num_partitions() && shuffle()==r.shuffle();}
std::string Repartition::arg_string(int32_t) const {return std::to_string(num_partitions())+", "+(shuffle()?"true":"false");}
AnyTreeNode::JsonFields Repartition::json_fields() const {return {{"numPartitions",std::to_string(num_partitions())},{"shuffle",shuffle()?"true":"false"},{"child",child()->to_json()}};}
namespace {
PartitioningPtr prepare_partitioning(PlanningOwnerAccess &access,const Expression::Children &expressions,int32_t count) {
    if (expressions.empty()) return NodeFactory<RoundRobinPartitioning>::make(access,count);
    SortOrder::Ordering sorts;
    for (const auto &expression:expressions) if (auto sort=access.cast<const SortOrder>(expression)) sorts.push_back(std::move(sort));
    require(sorts.empty() || sorts.size()==expressions.size(),"partitionExpressions must be all SortOrder or none SortOrder");
    if (!sorts.empty()) return NodeFactory<RangePartitioning>::make(access,std::move(sorts),count);
    return NodeFactory<HashPartitioning>::make(access,expressions,count);
}
}
void HasPartitionExpressions::check_partition_options() const {
    require(!opt_num_partitions() || !opt_advisory_partition_size(),"optNumPartitions and optAdvisoryPartitionSize are mutually exclusive");
    for (const auto &expression:partition_expressions()) require(bool(expression),"missing partition expression");
}
PartitioningPtr HasPartitionExpressions::compute_partitioning() const {auto access=CurrentAccess::get();return prepare_partitioning(access,partition_expressions(),num_partitions());}
bool HasPartitionExpressions::same_partition_expression_parameters(const HasPartitionExpressions &other) const {
    if (opt_num_partitions()!=other.opt_num_partitions() || opt_advisory_partition_size()!=other.opt_advisory_partition_size() || partition_expressions().size()!=other.partition_expressions().size()) return false;
    for (size_t i=0;i<partition_expressions().size();++i) if (!partition_expressions()[i]->fast_equals(*other.partition_expressions()[i])) return false;return true;
}
size_t HasPartitionExpressions::partition_expression_parameter_hash() const {
    size_t hash=0;
    if (const auto count=opt_num_partitions()) hash^=std::hash<int32_t>{}(*count)+1;
    if (const auto advisory=opt_advisory_partition_size()) hash^=std::hash<int64_t>{}(*advisory)+2;
    for (const auto &e:partition_expressions()) hash^=e->hash_code()+0x9e3779b9+(hash<<6)+(hash>>2);return hash;
}
RepartitionByExpression::GCArgs RepartitionByExpression::prepare(PlanningOwnerAccess &access,Expressions expressions,Ptr child,std::optional<int32_t> count,std::optional<int64_t> advisory,PartitionExpressionOptions options) {
    Children raw{std::move(child)};auto origin=capture_origin();
    auto children=UnaryLike<LogicalPlan>::prepare_children(access,std::move(raw));
    const auto actual_count=count.value_or(options.num_shuffle_partitions);
    require(actual_count>0,"Number of partitions must be positive");
    require(!count || !advisory,"optNumPartitions and optAdvisoryPartitionSize are mutually exclusive");
    for (const auto &expression:expressions) require(bool(expression),"missing partition expression");
    PartitioningPtr partitioning;
    if (actual_count==1) partitioning=SinglePartition::instance();else partitioning=prepare_partitioning(access,expressions,actual_count);
    StoredExpressions stored;stored.reserve(expressions.size());for (const auto &expression:expressions) stored.push_back(access.member(expression));
    return {std::move(origin),std::move(children),actual_count,options,{std::move(stored),count,advisory,access.member(partitioning)}};
}
RepartitionByExpression::RepartitionByExpression(PlanningOwnerAccess &access,GCArgs &&args) noexcept
    :RepartitionOperation(access,std::move(args.origin),std::move(args.children)),HasPartitionExpressions(args.count,args.options),fields_(std::move(args.fields)) {}
LogicalPlan::Ptr RepartitionByExpression::copy_with_expressions(Expressions expressions) const {return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<RepartitionByExpression>::make(planning_access,std::move(expressions),child(),opt_num_partitions(),opt_advisory_partition_size(),partition_expression_options()); }();}
LogicalPlan::Ptr RepartitionByExpression::copy_with_children(Children children) const {return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<RepartitionByExpression>::make(planning_access,partition_expressions(),children.at(0),opt_num_partitions(),opt_advisory_partition_size(),partition_expression_options()); }();}
std::string RepartitionByExpression::arg_string(int32_t fields) const {return partition_args(*this,fields);}
std::string RepartitionByExpression::code_arguments() const {return expression_string(partition_expressions(),std::numeric_limits<int32_t>::max())+','+child()->as_code()+','+optional_string(opt_num_partitions())+','+optional_string(opt_advisory_partition_size());}
AnyTreeNode::JsonFields RepartitionByExpression::json_fields() const {return partition_json(*this,*child());}
RebalancePartitions::GCArgs RebalancePartitions::prepare(PlanningOwnerAccess &access,Expressions expressions,Ptr child,std::optional<int32_t> count,std::optional<int64_t> advisory,PartitionExpressionOptions options) {
    Children raw{std::move(child)};auto origin=capture_origin();
    auto children=UnaryLike<LogicalPlan>::prepare_children(access,std::move(raw));
    const auto actual_count=count.value_or(options.num_shuffle_partitions);
    require(actual_count>0,"Number of partitions must be positive");
    require(!count || !advisory,"optNumPartitions and optAdvisoryPartitionSize are mutually exclusive");
    for (const auto &expression:expressions) require(bool(expression),"missing partition expression");
    PartitioningPtr partitioning;
    partitioning=prepare_partitioning(access,expressions,actual_count);
    StoredExpressions stored;stored.reserve(expressions.size());for (const auto &expression:expressions) stored.push_back(access.member(expression));
    return {std::move(origin),std::move(children),actual_count,options,{std::move(stored),count,advisory,access.member(partitioning)}};
}
RebalancePartitions::RebalancePartitions(PlanningOwnerAccess &access,GCArgs &&args) noexcept
    :UnaryNode(access,std::move(args.origin),std::move(args.children)),HasPartitionExpressions(args.count,args.options),fields_(std::move(args.fields)) {}
LogicalPlan::Ptr RebalancePartitions::copy_with_expressions(Expressions expressions) const {return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<RebalancePartitions>::make(planning_access,std::move(expressions),child(),opt_num_partitions(),opt_advisory_partition_size(),partition_expression_options()); }();}
LogicalPlan::Ptr RebalancePartitions::copy_with_children(Children children) const {return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<RebalancePartitions>::make(planning_access,partition_expressions(),children.at(0),opt_num_partitions(),opt_advisory_partition_size(),partition_expression_options()); }();}
std::string RebalancePartitions::arg_string(int32_t fields) const {return partition_args(*this,fields);}
std::string RebalancePartitions::code_arguments() const {return expression_string(partition_expressions(),std::numeric_limits<int32_t>::max())+','+child()->as_code()+','+optional_string(opt_num_partitions())+','+optional_string(opt_advisory_partition_size());}
AnyTreeNode::JsonFields RebalancePartitions::json_fields() const {return partition_json(*this,*child());}
} // namespace lemo::catalyst
