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
#include "cspark/catalyst/plans/physical/partitioning.hpp"
#include "cspark/catalyst/expressions/expression_set.hpp"
#include <unordered_map>
#include <typeinfo>

namespace cspark::catalyst {
namespace {
void require(bool value,const char *message) {if (!value) throw std::invalid_argument(message);}
void check_keys(const Expression::Children &keys) {for (const auto &key:keys) require(bool(key),"missing partition expression");}
Expression::Children order_children(const SortOrder::Ordering &ordering) {Expression::Children result(ordering.begin(),ordering.end());check_keys(result);return result;}
Expression::Children expression_partitionings(const std::vector<PartitioningPtr> &values) {
    Expression::Children result;for (const auto &value:values) {require(bool(value),"missing partitioning");if (auto e=std::dynamic_pointer_cast<const Expression>(value)) result.push_back(e);}return result;
}
int32_t common_count(const std::vector<PartitioningPtr> &values) {
    require(!values.empty(),"PartitioningCollection requires the same numPartitions");
    const auto count=values.front()->num_partitions();
    for (const auto &value:values) require(value->num_partitions()==count,"PartitioningCollection requires the same numPartitions");return count;
}
bool clustered_match(const Expression::Children &keys,const ClusteredDistribution &distribution) {
    if (distribution.require_all_cluster_keys()) return distribution.are_all_cluster_keys_matched(keys);
    for (const auto &key:keys) if (std::none_of(distribution.clustering().begin(),distribution.clustering().end(),[&](const auto &required){return key->semantic_equals(*required);})) return false;
    return true;
}
bool collection_compatible(const ShuffleSpec &self,const ShuffleSpec &other) {
    const auto *collection=dynamic_cast<const ShuffleSpecCollection *>(&other);
    return collection && std::any_of(collection->specs().begin(),collection->specs().end(),[&](const auto &spec){return self.is_compatible_with(*spec);});
}
std::string expr_string(const Expression::Children &expressions,size_t fields) {
    std::string result="[";for (size_t i=0;i<std::min(expressions.size(),fields);++i) {if (i) result+=", ";result+=expressions[i]->simple_string(fields);}return result+']';
}
std::string expr_json(const Expression::Children &expressions) {
    std::string result="[";for (const auto &e:expressions) {if (result.size()>1) result+=',';result+=e->to_json();}return result+']';
}
bool overlap(const std::set<size_t> &a,const std::set<size_t> &b) {for (auto p:a) if (b.count(p)) return true;return false;}
}
PartitioningPtr UnspecifiedDistribution::create_partitioning(int32_t) const {throw std::logic_error("UnspecifiedDistribution does not have default partitioning");}
PartitioningPtr AllTuples::create_partitioning(int32_t count) const {require(count==1,"AllTuples can only have 1 partition");return SinglePartition::instance();}
ClusteredDistribution::ClusteredDistribution(Expression::Children clustering,bool all,std::optional<int32_t> count)
    :clustering_(std::move(clustering)),require_all_(all),required_(count) {require(!clustering_.empty(),"ClusteredDistribution requires nonempty clustering; use AllTuples");check_keys(clustering_);}
bool ClusteredDistribution::are_all_cluster_keys_matched(const Expression::Children &keys) const {
    if (keys.size()!=clustering_.size()) return false;
    for (size_t i=0;i<keys.size();++i) if (!keys[i]->semantic_equals(*clustering_[i])) return false;return true;
}
PartitioningPtr ClusteredDistribution::create_partitioning(int32_t count) const {require(!required_ || *required_==count,"ClusteredDistribution partition count mismatch");return std::make_shared<HashPartitioning>(clustering_,count);}
OrderedDistribution::OrderedDistribution(SortOrder::Ordering ordering):ordering_(std::move(ordering)) {require(!ordering_.empty(),"OrderedDistribution requires nonempty ordering; use AllTuples");order_children(ordering_);}
bool OrderedDistribution::are_all_cluster_keys_matched(const Expression::Children &keys) const {
    if (keys.size()!=ordering_.size()) return false;
    for (size_t i=0;i<keys.size();++i) if (!keys[i]->semantic_equals(*ordering_[i]->child())) return false;return true;
}
PartitioningPtr OrderedDistribution::create_partitioning(int32_t count) const {return std::make_shared<RangePartitioning>(ordering_,count);}
bool BroadcastMode::operator==(const BroadcastMode &other) const {return this==&other || (typeid(*this)==typeid(other) && same_parameters(other));}
BroadcastMode::Ptr IdentityBroadcastMode::instance() {static auto mode=std::make_shared<const IdentityBroadcastMode>();return mode;}
BroadcastDistribution::BroadcastDistribution(BroadcastMode::Ptr mode):mode_(std::move(mode)) {require(bool(mode_),"missing broadcast mode");}
PartitioningPtr BroadcastDistribution::create_partitioning(int32_t count) const {require(count==1,"BroadcastDistribution can only have 1 partition");return std::make_shared<BroadcastPartitioning>(mode_);}
bool Partitioning::satisfies(const Distribution &required) const {const auto count=required.required_num_partitions();return (!count || *count==num_partitions()) && satisfies0(required);}
bool Partitioning::satisfies0(const Distribution &required) const {return dynamic_cast<const UnspecifiedDistribution *>(&required) || (dynamic_cast<const AllTuples *>(&required) && num_partitions()==1);}
ShuffleSpecPtr Partitioning::create_shuffle_spec(const ClusteredDistribution &,ShuffleSpecOptions) const {throw std::logic_error("Unexpected partitioning for ShuffleSpec");}
bool Partitioning::operator==(const Partitioning &other) const {return this==&other || (typeid(*this)==typeid(other) && same_partitioning_parameters(other));}
PartitioningPtr SinglePartition::instance() {static auto value=std::make_shared<const SinglePartition>();return value;}
bool SinglePartition::satisfies0(const Distribution &required) const {return !dynamic_cast<const BroadcastDistribution *>(&required);}
ShuffleSpecPtr SinglePartition::create_shuffle_spec(const ClusteredDistribution &,ShuffleSpecOptions) const {return SinglePartitionShuffleSpec::instance();}
HashPartitioningLike::HashPartitioningLike(Children keys):keys_(std::move(keys)) {check_keys(keys_);}
bool HashPartitioningLike::satisfies0(const Distribution &required) const {
    if (Partitioning::satisfies0(required)) return true;
    const auto *clustered=dynamic_cast<const ClusteredDistribution *>(&required);return clustered && clustered_match(expressions(),*clustered);
}
bool HashPartitioningLike::same_partitioning_parameters(const Partitioning &other) const {return fast_equals(dynamic_cast<const Expression &>(other));}
ShuffleSpecPtr HashPartitioning::create_shuffle_spec(const ClusteredDistribution &distribution,ShuffleSpecOptions options) const {
    return std::make_shared<HashShuffleSpec>(std::dynamic_pointer_cast<const HashPartitioning>(clone()),distribution,options);
}
Expression::Ptr HashPartitioning::partition_id_expression() const {throw std::logic_error("Native hash partitionIdExpression binding is not ported");}
std::string HashPartitioning::arg_string(size_t fields) const {return expr_string(expressions(),fields)+", "+std::to_string(count_);}
std::string HashPartitioning::code_arguments() const {return arg_string(expressions().size());}
AnyTreeNode::JsonFields HashPartitioning::json_fields() const {return {{"expressions",expr_json(expressions())},{"numPartitions",std::to_string(count_)}};}
CoalescedHashPartitioning::CoalescedHashPartitioning(std::shared_ptr<const HashPartitioning> from,std::vector<CoalescedBoundary> partitions)
    :HashPartitioningLike(from?from->expressions():Children{}),from_(std::move(from)),partitions_(std::move(partitions)) {require(bool(from_),"missing original HashPartitioning");}
ShuffleSpecPtr CoalescedHashPartitioning::create_shuffle_spec(const ClusteredDistribution &distribution,ShuffleSpecOptions options) const {return std::make_shared<CoalescedHashShuffleSpec>(from_->create_shuffle_spec(distribution,options),partitions_);}
Expression::Ptr CoalescedHashPartitioning::copy_with_children(Children children) const {return std::make_shared<CoalescedHashPartitioning>(std::dynamic_pointer_cast<const HashPartitioning>(from_->with_new_children(std::move(children))),partitions_);}
bool CoalescedHashPartitioning::same_parameters(const Expression &other) const {const auto &p=static_cast<const CoalescedHashPartitioning &>(other);return partitions_==p.partitions_ && from_->fast_equals(*p.from_);}
size_t CoalescedHashPartitioning::parameter_hash() const {size_t hash=from_->hash_code();for (const auto &b:partitions_) hash^=std::hash<int32_t>{}(b.start_reducer_index)+(hash<<6)+(hash>>2)+std::hash<int32_t>{}(b.end_reducer_index);return hash;}
std::string CoalescedHashPartitioning::arg_string(size_t fields) const {return from_->simple_string(fields)+", "+std::to_string(partitions_.size());}
std::string CoalescedHashPartitioning::code_arguments() const {std::string result=from_->as_code()+",{";for (size_t i=0;i<partitions_.size();++i) {if (i) result+=',';result+="{"+std::to_string(partitions_[i].start_reducer_index)+','+std::to_string(partitions_[i].end_reducer_index)+"}";}return result+'}';}
AnyTreeNode::JsonFields CoalescedHashPartitioning::json_fields() const {std::string boundaries="[";for (const auto &b:partitions_) {if (boundaries.size()>1) boundaries+=',';boundaries+="["+std::to_string(b.start_reducer_index)+','+std::to_string(b.end_reducer_index)+"]";}return {{"from",from_->to_json()},{"partitions",boundaries+']'}};}
RangePartitioning::RangePartitioning(SortOrder::Ordering ordering,int32_t count):ordering_(std::move(ordering)),children_(order_children(ordering_)),count_(count) {}
bool RangePartitioning::satisfies0(const Distribution &required) const {
    if (Partitioning::satisfies0(required)) return true;
    if (const auto *ordered=dynamic_cast<const OrderedDistribution *>(&required)) {
        for (size_t i=0;i<std::min(ordering_.size(),ordered->ordering().size());++i) if (!ordering_[i]->fast_equals(*ordered->ordering()[i])) return false;return true;
    }
    if (const auto *clustered=dynamic_cast<const ClusteredDistribution *>(&required)) {Children keys;for (const auto &order:ordering_) keys.push_back(order->child());return clustered_match(keys,*clustered);}return false;
}
bool RangePartitioning::same_partitioning_parameters(const Partitioning &other) const {return fast_equals(dynamic_cast<const Expression &>(other));}
Expression::Ptr RangePartitioning::copy_with_children(Children children) const {
    SortOrder::Ordering ordering;for (const auto &child:children) {auto order=std::dynamic_pointer_cast<const SortOrder>(child);require(bool(order),"RangePartitioning children require SortOrder");ordering.push_back(std::move(order));}return std::make_shared<RangePartitioning>(std::move(ordering),count_);
}
ShuffleSpecPtr RangePartitioning::create_shuffle_spec(const ClusteredDistribution &distribution,ShuffleSpecOptions) const {return std::make_shared<RangeShuffleSpec>(count_,distribution);}
std::string RangePartitioning::arg_string(size_t fields) const {return expr_string(children_,fields)+", "+std::to_string(count_);}
std::string RangePartitioning::code_arguments() const {return arg_string(children_.size());}
AnyTreeNode::JsonFields RangePartitioning::json_fields() const {return {{"ordering",expr_json(children_)},{"numPartitions",std::to_string(count_)}};}
PartitioningCollection::PartitioningCollection(std::vector<PartitioningPtr> values):partitionings_(std::move(values)),children_(expression_partitionings(partitionings_)),count_(common_count(partitionings_)) {}
bool PartitioningCollection::satisfies0(const Distribution &required) const {return std::any_of(partitionings_.begin(),partitionings_.end(),[&](const auto &p){return p->satisfies(required);});}
bool PartitioningCollection::same_partitioning_parameters(const Partitioning &other) const {
    const auto &c=static_cast<const PartitioningCollection &>(other);if (partitionings_.size()!=c.partitionings_.size()) return false;
    for (size_t i=0;i<partitionings_.size();++i) if (!(*partitionings_[i]==*c.partitionings_[i])) return false;return true;
}
bool PartitioningCollection::same_parameters(const Expression &other) const {return same_partitioning_parameters(static_cast<const PartitioningCollection &>(other));}
size_t PartitioningCollection::parameter_hash() const {size_t hash=partitionings_.size();for (const auto &p:partitionings_) {const auto *value=p.get();hash^=typeid(*value).hash_code()+static_cast<size_t>(p->num_partitions())+(hash<<6)+(hash>>2);}return hash;}
Expression::Ptr PartitioningCollection::copy_with_children(Children children) const {
    std::vector<PartitioningPtr> values;size_t next=0;
    for (const auto &p:partitionings_) {
        if (dynamic_cast<const Expression *>(p.get())) {require(next<children.size(),"PartitioningCollection expression child arity");auto replacement=std::dynamic_pointer_cast<const Partitioning>(children[next++]);require(bool(replacement),"PartitioningCollection expression requires Partitioning");values.push_back(std::move(replacement));}
        else values.push_back(p);
    }
    require(next==children.size(),"PartitioningCollection expression child arity");return std::make_shared<PartitioningCollection>(std::move(values));
}
ShuffleSpecPtr PartitioningCollection::create_shuffle_spec(const ClusteredDistribution &distribution,ShuffleSpecOptions options) const {std::vector<ShuffleSpecPtr> specs;for (const auto &p:partitionings_) if (p->satisfies(distribution)) specs.push_back(p->create_shuffle_spec(distribution,options));return std::make_shared<ShuffleSpecCollection>(std::move(specs));}
std::string PartitioningCollection::arg_string(size_t fields) const {return expr_string(children_,fields)+", "+std::to_string(partitionings_.size())+" alternatives";}
std::string PartitioningCollection::code_arguments() const {return arg_string(children_.size());}
AnyTreeNode::JsonFields PartitioningCollection::json_fields() const {return {{"expressionPartitionings",expr_json(children_)},{"partitioningCount",std::to_string(partitionings_.size())}};}
BroadcastPartitioning::BroadcastPartitioning(BroadcastMode::Ptr mode):mode_(std::move(mode)) {require(bool(mode_),"missing broadcast mode");}
bool BroadcastPartitioning::satisfies0(const Distribution &required) const {if (dynamic_cast<const UnspecifiedDistribution *>(&required)) return true;const auto *b=dynamic_cast<const BroadcastDistribution *>(&required);return b && *mode_==*b->mode();}
bool BroadcastPartitioning::same_partitioning_parameters(const Partitioning &other) const {return *mode_==*static_cast<const BroadcastPartitioning &>(other).mode_;}
PartitioningPtr ShuffleSpec::create_partitioning(const Expression::Children &) const {throw std::logic_error("ShuffleSpec createPartitioning is unsupported");}
ShuffleSpecPtr SinglePartitionShuffleSpec::instance() {static auto spec=std::make_shared<const SinglePartitionShuffleSpec>();return spec;}
bool RangeShuffleSpec::is_compatible_with(const ShuffleSpec &other) const {if (dynamic_cast<const SinglePartitionShuffleSpec *>(&other)) return count_==1;return collection_compatible(*this,other);}
HashShuffleSpec::HashShuffleSpec(std::shared_ptr<const HashPartitioning> partitioning,ClusteredDistribution distribution,ShuffleSpecOptions options)
    :partitioning_(std::move(partitioning)),distribution_(std::move(distribution)),options_(options) {require(bool(partitioning_),"missing HashShuffleSpec partitioning");}
const HashShuffleSpec::KeyPositions &HashShuffleSpec::hash_key_positions() const {
    std::call_once(positions_once_,[&] {
        std::unordered_map<Expression::Ptr,std::set<size_t>,ExpressionHash,StructuralExpressionEquals> map;
        for (size_t i=0;i<distribution_.clustering().size();++i) map[distribution_.clustering()[i]->canonicalized()].insert(i);
        KeyPositions result;for (const auto &key:partitioning_->expressions()) {auto found=map.find(key->canonicalized());result.push_back(found==map.end()?std::set<size_t>{}:found->second);}positions_=std::move(result);
    });return positions_;
}
bool HashShuffleSpec::is_compatible_with(const ShuffleSpec &other) const {
    if (dynamic_cast<const SinglePartitionShuffleSpec *>(&other)) return num_partitions()==1;
    if (const auto *hash=dynamic_cast<const HashShuffleSpec *>(&other)) {
        if (distribution_.clustering().size()!=hash->distribution_.clustering().size() || num_partitions()!=hash->num_partitions() || partitioning_->expressions().size()!=hash->partitioning_->expressions().size()) return false;
        const auto &left=hash_key_positions(),&right=hash->hash_key_positions();for (size_t i=0;i<left.size();++i) if (!overlap(left[i],right[i])) return false;return true;
    }
    return collection_compatible(*this,other);
}
bool HashShuffleSpec::can_create_partitioning() const {return !options_.require_all_cluster_keys_for_co_partition || distribution_.are_all_cluster_keys_matched(partitioning_->expressions());}
PartitioningPtr HashShuffleSpec::create_partitioning(const Expression::Children &clustering) const {
    Expression::Children keys;for (const auto &positions:hash_key_positions()) {if (positions.empty()) throw std::out_of_range("HashShuffleSpec key has no clustering position");keys.push_back(clustering.at(*positions.begin()));}return std::make_shared<HashPartitioning>(std::move(keys),num_partitions());
}
CoalescedHashShuffleSpec::CoalescedHashShuffleSpec(ShuffleSpecPtr from,std::vector<CoalescedBoundary> partitions):from_(std::move(from)),partitions_(std::move(partitions)) {require(bool(from_),"missing parent ShuffleSpec");}
bool CoalescedHashShuffleSpec::is_compatible_with(const ShuffleSpec &other) const {
    if (dynamic_cast<const SinglePartitionShuffleSpec *>(&other)) return num_partitions()==1;
    if (const auto *coalesced=dynamic_cast<const CoalescedHashShuffleSpec *>(&other)) return partitions_==coalesced->partitions_ && from_->is_compatible_with(*coalesced->from_);
    return collection_compatible(*this,other);
}
ShuffleSpecCollection::ShuffleSpecCollection(std::vector<ShuffleSpecPtr> specs):specs_(std::move(specs)) {for (const auto &spec:specs_) require(bool(spec),"missing ShuffleSpec");}
int32_t ShuffleSpecCollection::num_partitions() const {require(!specs_.empty(),"expected specs to be non-empty");return specs_.front()->num_partitions();}
bool ShuffleSpecCollection::is_compatible_with(const ShuffleSpec &other) const {return std::any_of(specs_.begin(),specs_.end(),[&](const auto &spec){return spec->is_compatible_with(other);});}
bool ShuffleSpecCollection::can_create_partitioning() const {return std::all_of(specs_.begin(),specs_.end(),[](const auto &spec){return spec->can_create_partitioning();});}
PartitioningPtr ShuffleSpecCollection::create_partitioning(const Expression::Children &clustering) const {
    // Source checks distinct count before head: an empty collection fails here.
    require(!specs_.empty(),"expected all specs to have the same number of partitions");const auto count=specs_.front()->num_partitions();for (const auto &spec:specs_) require(spec->num_partitions()==count,"expected all specs to have the same number of partitions");return specs_.front()->create_partitioning(clustering);
}
} // namespace cspark::catalyst
