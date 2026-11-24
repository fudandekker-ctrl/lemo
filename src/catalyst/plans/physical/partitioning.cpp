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
    Expression::Children result;for (const auto &value:values) {require(bool(value),"missing partitioning");if (auto e=execution::CurrentAccess::get().cast<const Expression>(value)) result.push_back(e);}return result;
}
int32_t common_count(const std::vector<PartitioningPtr> &values) {
    require(!values.empty(),"PartitioningCollection requires the same numPartitions");
    const auto count=values.front()->num_partitions();
    for (const auto &value:values) require(value->num_partitions()==count,"PartitioningCollection requires the same numPartitions");return count;
}
bool clustered_match(const Expression::Children &keys,const ClusteredDistribution &distribution) {
    if (distribution.require_all_cluster_keys()) return distribution.are_all_cluster_keys_matched(keys);
    const auto clustering = distribution.clustering();
    for (const auto &key:keys) if (std::none_of(clustering.begin(),clustering.end(),[&](const auto &required){return key->semantic_equals(*required);})) return false;
    return true;
}
bool collection_compatible(const ShuffleSpec &self,const ShuffleSpec &other) {
    const auto *collection=dynamic_cast<const ShuffleSpecCollection *>(&other);
    if (!collection) return false;
    const auto specs = collection->specs();
    return std::any_of(specs.begin(), specs.end(), [&](const auto &spec) { return self.is_compatible_with(*spec); });
}
template<class Sequence> std::string expr_string(const Sequence &expressions,size_t fields) {
    std::string result="[";for (size_t i=0;i<std::min(expressions.size(),fields);++i) {if (i) result+=", ";result+=expressions[i]->simple_string(fields);}return result+']';
}
template<class Sequence> std::string expr_json(const Sequence &expressions) {
    std::string result="[";for (const auto &e:expressions) {if (result.size()>1) result+=',';result+=e->to_json();}return result+']';
}
bool overlap(const std::set<size_t> &a,const std::set<size_t> &b) {for (auto p:a) if (b.count(p)) return true;return false;}
}
PartitioningPtr UnspecifiedDistribution::create_partitioning(int32_t) const {throw std::logic_error("UnspecifiedDistribution does not have default partitioning");}
PartitioningPtr AllTuples::create_partitioning(int32_t count) const {require(count==1,"AllTuples can only have 1 partition");return SinglePartition::instance();}
ClusteredDistribution::Prepared ClusteredDistribution::prepare(execution::PlanningOwnerAccess &access,
        Expression::Children clustering, bool all, std::optional<int32_t> count) {
    require(!clustering.empty(), "ClusteredDistribution requires nonempty clustering; use AllTuples");
    check_keys(clustering);
    StoredExpressions stored;
    stored.reserve(clustering.size());
    for (auto key : clustering) stored.push_back(access.member(key));
    return {{{std::move(stored), all, count}}};
}
ClusteredDistribution::ClusteredDistribution(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
bool ClusteredDistribution::are_all_cluster_keys_matched(const Expression::Children &keys) const {
    if (keys.size()!=clustering().size()) return false;
    for (size_t i=0;i<keys.size();++i) if (!keys[i]->semantic_equals(*clustering()[i])) return false;return true;
}
PartitioningPtr ClusteredDistribution::create_partitioning(int32_t count) const {
    auto access = execution::CurrentAccess::get(); require(!required_num_partitions() || *required_num_partitions()==count,"ClusteredDistribution partition count mismatch");return NodeFactory<HashPartitioning>::make(access, clustering(),count);}
OrderedDistribution::Prepared OrderedDistribution::prepare(execution::PlanningOwnerAccess &access, SortOrder::Ordering ordering) {
    require(!ordering.empty(), "OrderedDistribution requires nonempty ordering; use AllTuples");
    order_children(ordering);
    StoredOrdering stored;
    stored.reserve(ordering.size());
    for (auto order : ordering) stored.push_back(access.member(order));
    return {{{std::move(stored)}}};
}
OrderedDistribution::OrderedDistribution(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
bool OrderedDistribution::are_all_cluster_keys_matched(const Expression::Children &keys) const {
    if (keys.size()!=ordering().size()) return false;
    for (size_t i=0;i<keys.size();++i) if (!keys[i]->semantic_equals(*ordering()[i]->child())) return false;return true;
}
PartitioningPtr OrderedDistribution::create_partitioning(int32_t count) const {
    auto access = execution::CurrentAccess::get(); return NodeFactory<RangePartitioning>::make(access, ordering(),count);}
bool BroadcastMode::operator==(const BroadcastMode &other) const {return this==&other || (typeid(*this)==typeid(other) && same_parameters(other));}
BroadcastMode::Ptr IdentityBroadcastMode::instance() {
    auto access = execution::CurrentAccess::get();
    return access.host_service<IdentityBroadcastMode>("physical.identity_broadcast_mode", [](execution::PlanningOwnerAccess &owner) {
        return NodeFactory<IdentityBroadcastMode>::make(owner);
    });
}
BroadcastDistribution::Prepared BroadcastDistribution::prepare(execution::PlanningOwnerAccess &access, BroadcastMode::Ptr mode) {
    require(bool(mode), "missing broadcast mode");
    return {{{access.member(mode)}}};
}
BroadcastDistribution::BroadcastDistribution(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
PartitioningPtr BroadcastDistribution::create_partitioning(int32_t count) const {
    auto access = execution::CurrentAccess::get(); require(count==1,"BroadcastDistribution can only have 1 partition");return NodeFactory<BroadcastPartitioning>::make(access, mode());}
bool Partitioning::satisfies(const Distribution &required) const {const auto count=required.required_num_partitions();return (!count || *count==num_partitions()) && satisfies0(required);}
bool Partitioning::satisfies0(const Distribution &required) const {return dynamic_cast<const UnspecifiedDistribution *>(&required) || (dynamic_cast<const AllTuples *>(&required) && num_partitions()==1);}
ShuffleSpecPtr Partitioning::create_shuffle_spec(const ClusteredDistribution &,ShuffleSpecOptions) const {throw std::logic_error("Unexpected partitioning for ShuffleSpec");}
bool Partitioning::operator==(const Partitioning &other) const {return this==&other || (typeid(*this)==typeid(other) && same_partitioning_parameters(other));}
PartitioningPtr SinglePartition::instance() {
    auto access = execution::CurrentAccess::get();
    return access.host_service<SinglePartition>("physical.single_partition", [](execution::PlanningOwnerAccess &owner) {
        return NodeFactory<SinglePartition>::make(owner);
    });
}
bool SinglePartition::satisfies0(const Distribution &required) const {return !dynamic_cast<const BroadcastDistribution *>(&required);}
ShuffleSpecPtr SinglePartition::create_shuffle_spec(const ClusteredDistribution &,ShuffleSpecOptions) const {return SinglePartitionShuffleSpec::instance();}
HashPartitioningLike::GCBase HashPartitioningLike::prepare_base(execution::PlanningOwnerAccess &access, Children keys) {
    check_keys(keys);
    StoredKeys stored;
    stored.reserve(keys.size());
    for (auto key : keys) stored.push_back(access.member(key));
    return {capture_origin(), std::move(stored)};
}
bool HashPartitioningLike::satisfies0(const Distribution &required) const {
    if (Partitioning::satisfies0(required)) return true;
    const auto *clustered=dynamic_cast<const ClusteredDistribution *>(&required);return clustered && clustered_match(expressions(),*clustered);
}
bool HashPartitioningLike::same_partitioning_parameters(const Partitioning &other) const {return fast_equals(dynamic_cast<const Expression &>(other));}
ShuffleSpecPtr HashPartitioning::create_shuffle_spec(const ClusteredDistribution &distribution,ShuffleSpecOptions options) const {
    auto access = execution::CurrentAccess::get();
    return NodeFactory<HashShuffleSpec>::make(access, execution::CurrentAccess::get().cast<const HashPartitioning>(clone()),execution::CurrentAccess::local_self(distribution),options);
}
Expression::Ptr HashPartitioning::partition_id_expression() const {throw std::logic_error("Native hash partitionIdExpression binding is not ported");}
std::string HashPartitioning::arg_string(size_t fields) const {return expr_string(expressions(),fields)+", "+std::to_string(num_partitions());}
std::string HashPartitioning::code_arguments() const {return arg_string(expressions().size());}
AnyTreeNode::JsonFields HashPartitioning::json_fields() const {return {{"expressions",expr_json(expressions())},{"numPartitions",std::to_string(num_partitions())}};}
CoalescedHashPartitioning::Prepared CoalescedHashPartitioning::prepare(execution::PlanningOwnerAccess &access,
        execution::PlanningBorrow<const HashPartitioning> from, std::vector<CoalescedBoundary> partitions) {
    require(bool(from), "missing original HashPartitioning");
    StoredBoundaries stored;
    stored.reserve(partitions.size());
    for (const auto &boundary : partitions) stored.emplace_back(boundary.start_reducer_index, boundary.end_reducer_index);
    return {{prepare_base(access, from->expressions()), {access.member(from), std::move(stored)}}};
}
CoalescedHashPartitioning::CoalescedHashPartitioning(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : HashPartitioningLike(access, std::move(args.base)), fields_(std::move(args.fields)) {}
std::vector<CoalescedBoundary> CoalescedHashPartitioning::partitions() const {
    std::vector<CoalescedBoundary> result;
    result.reserve(fields_.get<1>().size());
    for (const auto &item : fields_.get<1>()) result.push_back({item.first, item.second});
    return result;
}
ShuffleSpecPtr CoalescedHashPartitioning::create_shuffle_spec(const ClusteredDistribution &distribution,ShuffleSpecOptions options) const {
    auto access = execution::CurrentAccess::get(); return NodeFactory<CoalescedHashShuffleSpec>::make(access, from()->create_shuffle_spec(distribution,options),partitions());}
Expression::Ptr CoalescedHashPartitioning::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get(); return NodeFactory<CoalescedHashPartitioning>::make(access, execution::CurrentAccess::get().cast<const HashPartitioning>(from()->with_new_children(std::move(children))),partitions());}
bool CoalescedHashPartitioning::same_parameters(const Expression &other) const {const auto &p=static_cast<const CoalescedHashPartitioning &>(other);return partitions()==p.partitions() && from()->fast_equals(*p.from());}
size_t CoalescedHashPartitioning::parameter_hash() const {size_t hash=from()->hash_code();for (const auto &b:partitions()) hash^=std::hash<int32_t>{}(b.start_reducer_index)+(hash<<6)+(hash>>2)+std::hash<int32_t>{}(b.end_reducer_index);return hash;}
std::string CoalescedHashPartitioning::arg_string(size_t fields) const {return from()->simple_string(fields)+", "+std::to_string(partitions().size());}
std::string CoalescedHashPartitioning::code_arguments() const {std::string result=from()->as_code()+",{";for (size_t i=0;i<partitions().size();++i) {if (i) result+=',';result+="{"+std::to_string(partitions()[i].start_reducer_index)+','+std::to_string(partitions()[i].end_reducer_index)+"}";}return result+'}';}
AnyTreeNode::JsonFields CoalescedHashPartitioning::json_fields() const {std::string boundaries="[";for (const auto &b:partitions()) {if (boundaries.size()>1) boundaries+=',';boundaries+="["+std::to_string(b.start_reducer_index)+','+std::to_string(b.end_reducer_index)+"]";}return {{"from",from()->to_json()},{"partitions",boundaries+']'}};}
RangePartitioning::Prepared RangePartitioning::prepare(execution::PlanningOwnerAccess &access,
        SortOrder::Ordering ordering, int32_t count) {
    const auto children = order_children(ordering);
    StoredOrdering stored_ordering;
    StoredChildren stored_children;
    stored_ordering.reserve(ordering.size());
    stored_children.reserve(children.size());
    for (auto order : ordering) stored_ordering.push_back(access.member(order));
    for (auto child : children) stored_children.push_back(access.member(child));
    return {{capture_origin(), {std::move(stored_ordering), std::move(stored_children), count}}};
}
RangePartitioning::RangePartitioning(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : Unevaluable(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
bool RangePartitioning::satisfies0(const Distribution &required) const {
    if (Partitioning::satisfies0(required)) return true;
    if (const auto *ordered=dynamic_cast<const OrderedDistribution *>(&required)) {
        for (size_t i=0;i<std::min(ordering().size(),ordered->ordering().size());++i) if (!ordering()[i]->fast_equals(*ordered->ordering()[i])) return false;return true;
    }
    if (const auto *clustered=dynamic_cast<const ClusteredDistribution *>(&required)) {Children keys;for (const auto &order:ordering()) keys.push_back(order->child());return clustered_match(keys,*clustered);}return false;
}
bool RangePartitioning::same_partitioning_parameters(const Partitioning &other) const {return fast_equals(dynamic_cast<const Expression &>(other));}
bool RangePartitioning::same_parameters(const Expression &other) const {
    return num_partitions() == static_cast<const RangePartitioning &>(other).num_partitions();
}
size_t RangePartitioning::parameter_hash() const { return std::hash<int32_t>{}(num_partitions()); }
Expression::Ptr RangePartitioning::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    SortOrder::Ordering ordering;for (const auto &child:children) { auto order=execution::CurrentAccess::get().cast<const SortOrder>(child);require(bool(order),"RangePartitioning children require SortOrder");ordering.push_back(std::move(order));}return NodeFactory<RangePartitioning>::make(access, std::move(ordering),num_partitions());
}
ShuffleSpecPtr RangePartitioning::create_shuffle_spec(const ClusteredDistribution &distribution,ShuffleSpecOptions) const {
    auto access = execution::CurrentAccess::get(); return NodeFactory<RangeShuffleSpec>::make(access, num_partitions(),execution::CurrentAccess::local_self(distribution));}
std::string RangePartitioning::arg_string(size_t fields) const {return expr_string(children(),fields)+", "+std::to_string(num_partitions());}
std::string RangePartitioning::code_arguments() const {return arg_string(children().size());}
AnyTreeNode::JsonFields RangePartitioning::json_fields() const {return {{"ordering",expr_json(children())},{"numPartitions",std::to_string(num_partitions())}};}
PartitioningCollection::Prepared PartitioningCollection::prepare(execution::PlanningOwnerAccess &access,
        std::vector<PartitioningPtr> partitionings) {
    const auto children = expression_partitionings(partitionings);
    const auto count = common_count(partitionings);
    StoredPartitionings stored_partitionings;
    StoredChildren stored_children;
    stored_partitionings.reserve(partitionings.size());
    stored_children.reserve(children.size());
    for (auto partitioning : partitionings) stored_partitionings.push_back(access.member(partitioning));
    for (auto child : children) stored_children.push_back(access.member(child));
    return {{capture_origin(), {std::move(stored_partitionings), std::move(stored_children), count}}};
}
PartitioningCollection::PartitioningCollection(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : Unevaluable(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
bool PartitioningCollection::satisfies0(const Distribution &required) const {
    const auto values = partitionings();
    return std::any_of(values.begin(), values.end(), [&](const auto &p) { return p->satisfies(required); });
}
bool PartitioningCollection::same_partitioning_parameters(const Partitioning &other) const {
    const auto &c=static_cast<const PartitioningCollection &>(other);if (partitionings().size()!=c.partitionings().size()) return false;
    for (size_t i=0;i<partitionings().size();++i) if (!(*partitionings()[i]==*c.partitionings()[i])) return false;return true;
}
bool PartitioningCollection::same_parameters(const Expression &other) const {return same_partitioning_parameters(static_cast<const PartitioningCollection &>(other));}
size_t PartitioningCollection::parameter_hash() const {size_t hash=partitionings().size();for (const auto &p:partitionings()) {const auto *value=p.get();hash^=typeid(*value).hash_code()+static_cast<size_t>(p->num_partitions())+(hash<<6)+(hash>>2);}return hash;}
Expression::Ptr PartitioningCollection::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();

    std::vector<PartitioningPtr> values;size_t next=0;
    for (const auto &p:partitionings()) {
        if (dynamic_cast<const Expression *>(p.get())) {require(next<children.size(),"PartitioningCollection expression child arity");auto replacement=execution::CurrentAccess::get().cast<const Partitioning>(children[next++]);require(bool(replacement),"PartitioningCollection expression requires Partitioning");values.push_back(std::move(replacement));}
        else values.push_back(p);
    }
    require(next==children.size(),"PartitioningCollection expression child arity");return NodeFactory<PartitioningCollection>::make(access, std::move(values));
}
ShuffleSpecPtr PartitioningCollection::create_shuffle_spec(const ClusteredDistribution &distribution,ShuffleSpecOptions options) const {
    auto access = execution::CurrentAccess::get(); std::vector<ShuffleSpecPtr> specs;for (const auto &p:partitionings()) if (p->satisfies(distribution)) specs.push_back(p->create_shuffle_spec(distribution,options));return NodeFactory<ShuffleSpecCollection>::make(access, std::move(specs));}
std::string PartitioningCollection::arg_string(size_t fields) const {return expr_string(children(),fields)+", "+std::to_string(partitionings().size())+" alternatives";}
std::string PartitioningCollection::code_arguments() const {return arg_string(children().size());}
AnyTreeNode::JsonFields PartitioningCollection::json_fields() const {return {{"expressionPartitionings",expr_json(children())},{"partitioningCount",std::to_string(partitionings().size())}};}
BroadcastPartitioning::Prepared BroadcastPartitioning::prepare(execution::PlanningOwnerAccess &access, BroadcastMode::Ptr mode) {
    require(bool(mode), "missing broadcast mode");
    return {{{access.member(mode)}}};
}
BroadcastPartitioning::BroadcastPartitioning(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
bool BroadcastPartitioning::satisfies0(const Distribution &required) const {if (dynamic_cast<const UnspecifiedDistribution *>(&required)) return true;const auto *b=dynamic_cast<const BroadcastDistribution *>(&required);return b && *mode()==*b->mode();}
bool BroadcastPartitioning::same_partitioning_parameters(const Partitioning &other) const {return *mode()==*static_cast<const BroadcastPartitioning &>(other).mode();}
PartitioningPtr ShuffleSpec::create_partitioning(const Expression::Children &) const {throw std::logic_error("ShuffleSpec createPartitioning is unsupported");}
ShuffleSpecPtr SinglePartitionShuffleSpec::instance() {
    auto access = execution::CurrentAccess::get();
    return access.host_service<SinglePartitionShuffleSpec>("physical.single_partition_shuffle_spec", [](execution::PlanningOwnerAccess &owner) {
        return NodeFactory<SinglePartitionShuffleSpec>::make(owner);
    });
}
bool RangeShuffleSpec::is_compatible_with(const ShuffleSpec &other) const {if (dynamic_cast<const SinglePartitionShuffleSpec *>(&other)) return num_partitions()==1;return collection_compatible(*this,other);}
HashShuffleSpec::Prepared HashShuffleSpec::prepare(execution::PlanningOwnerAccess &access,
        execution::PlanningBorrow<const HashPartitioning> partitioning,
        execution::PlanningBorrow<const ClusteredDistribution> distribution, ShuffleSpecOptions options) {
    require(bool(partitioning), "missing HashShuffleSpec partitioning");
    require(bool(distribution), "missing HashShuffleSpec distribution");
    return {{{access.member(partitioning), access.member(distribution),
        options.require_all_cluster_keys_for_co_partition, std::nullopt}}};
}
HashShuffleSpec::HashShuffleSpec(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
const HashShuffleSpec::KeyPositions &HashShuffleSpec::hash_key_positions() const {
    if (!fields_.get<3>()) {
        std::unordered_map<Expression::Ptr, std::set<size_t>, ExpressionHash, StructuralExpressionEquals> map;
        const auto clustering = distribution()->clustering();
        for (size_t i = 0; i < clustering.size(); ++i) map[clustering[i]->canonicalized()].insert(i);
        KeyPositions result;
        for (auto key : partitioning()->expressions()) {
            const auto found = map.find(key->canonicalized());
            result.push_back(found == map.end() ? std::set<size_t>{} : found->second);
        }
        fields_.get<3>().emplace(qualify_native(KeyPositionFacts{std::move(result)}));
    }
    return fields_.get<3>()->get().values;
}
bool HashShuffleSpec::is_compatible_with(const ShuffleSpec &other) const {
    if (dynamic_cast<const SinglePartitionShuffleSpec *>(&other)) return num_partitions()==1;
    if (const auto *hash=dynamic_cast<const HashShuffleSpec *>(&other)) {
        if (distribution()->clustering().size()!=hash->distribution()->clustering().size() || num_partitions()!=hash->num_partitions() || partitioning()->expressions().size()!=hash->partitioning()->expressions().size()) return false;
        const auto &left=hash_key_positions(),&right=hash->hash_key_positions();for (size_t i=0;i<left.size();++i) if (!overlap(left[i],right[i])) return false;return true;
    }
    return collection_compatible(*this,other);
}
bool HashShuffleSpec::can_create_partitioning() const {return !require_all_cluster_keys_for_co_partition() || distribution()->are_all_cluster_keys_matched(partitioning()->expressions());}
PartitioningPtr HashShuffleSpec::create_partitioning(const Expression::Children &clustering) const {
    auto access = execution::CurrentAccess::get();
    Expression::Children keys;for (const auto &positions:hash_key_positions()) { if (positions.empty()) throw std::out_of_range("HashShuffleSpec key has no clustering position");keys.push_back(clustering.at(*positions.begin()));}return NodeFactory<HashPartitioning>::make(access, std::move(keys),num_partitions());
}
CoalescedHashShuffleSpec::Prepared CoalescedHashShuffleSpec::prepare(execution::PlanningOwnerAccess &access,
        ShuffleSpecPtr from, std::vector<CoalescedBoundary> partitions) {
    require(bool(from), "missing parent ShuffleSpec");
    StoredBoundaries stored;
    stored.reserve(partitions.size());
    for (const auto &boundary : partitions) stored.emplace_back(boundary.start_reducer_index, boundary.end_reducer_index);
    return {{{access.member(from), std::move(stored)}}};
}
CoalescedHashShuffleSpec::CoalescedHashShuffleSpec(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
std::vector<CoalescedBoundary> CoalescedHashShuffleSpec::partitions() const {
    std::vector<CoalescedBoundary> result;
    result.reserve(fields_.get<1>().size());
    for (const auto &item : fields_.get<1>()) result.push_back({item.first, item.second});
    return result;
}
bool CoalescedHashShuffleSpec::is_compatible_with(const ShuffleSpec &other) const {
    if (dynamic_cast<const SinglePartitionShuffleSpec *>(&other)) return num_partitions()==1;
    if (const auto *coalesced=dynamic_cast<const CoalescedHashShuffleSpec *>(&other)) return partitions()==coalesced->partitions() && from()->is_compatible_with(*coalesced->from());
    return collection_compatible(*this,other);
}
ShuffleSpecCollection::Prepared ShuffleSpecCollection::prepare(execution::PlanningOwnerAccess &access, std::vector<ShuffleSpecPtr> specs) {
    StoredSpecs stored;
    stored.reserve(specs.size());
    for (auto spec : specs) {
        require(bool(spec), "missing ShuffleSpec");
        stored.push_back(access.member(spec));
    }
    return {{{std::move(stored)}}};
}
ShuffleSpecCollection::ShuffleSpecCollection(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
int32_t ShuffleSpecCollection::num_partitions() const {require(!specs().empty(),"expected specs to be non-empty");return specs().front()->num_partitions();}
bool ShuffleSpecCollection::is_compatible_with(const ShuffleSpec &other) const {
    const auto values = specs();
    return std::any_of(values.begin(), values.end(), [&](const auto &spec) { return spec->is_compatible_with(other); });
}
bool ShuffleSpecCollection::can_create_partitioning() const {
    const auto values = specs();
    return std::all_of(values.begin(), values.end(), [](const auto &spec) { return spec->can_create_partitioning(); });
}
PartitioningPtr ShuffleSpecCollection::create_partitioning(const Expression::Children &clustering) const {
    // Source checks distinct count before head: an empty collection fails here.
    require(!specs().empty(),"expected all specs to have the same number of partitions");const auto count=specs().front()->num_partitions();for (const auto &spec:specs()) require(spec->num_partitions()==count,"expected all specs to have the same number of partitions");return specs().front()->create_partitioning(clustering);
}
} // namespace cspark::catalyst
