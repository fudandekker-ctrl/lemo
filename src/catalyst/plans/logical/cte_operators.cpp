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
#include "cspark/catalyst/plans/logical/cte_operators.hpp"
namespace cspark::catalyst {
namespace {
void add_hash(size_t &hash, size_t next) { hash ^= next + (hash << 6) + (hash >> 2); }
bool equal_expressions(const LogicalPlan::Expressions &a, const LogicalPlan::Expressions &b) {
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
    return true;
}
size_t hash_attributes(const LogicalPlan::Attributes &attrs) {
    size_t hash = attrs.size(); for (const auto &a : attrs) add_hash(hash, a->hash_code()); return hash;
}
LogicalPlan::Attributes as_attributes(const LogicalPlan::Expressions &expressions, size_t size) {
    if (expressions.size() != size) throw std::invalid_argument("CTE output arity");
    LogicalPlan::Attributes attrs;
    for (const auto &expression : expressions) {
        auto a = std::dynamic_pointer_cast<const Attribute>(expression);
        if (!a) throw std::invalid_argument("CTE output requires Attribute");
        attrs.push_back(std::move(a));
    }
    return attrs;
}
void no_expressions(const LogicalPlan::Expressions &expressions) {
    if (!expressions.empty()) throw std::invalid_argument("CTE node has no ordinary expressions");
}
void no_children(const LogicalPlan::Children &children) {
    if (!children.empty()) throw std::invalid_argument("CTE reference has no children");
}
std::string attributes_json(const LogicalPlan::Attributes &attrs) {
    std::string result = "["; for (size_t i = 0; i < attrs.size(); ++i) { if (i) result += ','; result += attrs[i]->to_json(); } return result + ']';
}
const char *boolean(bool value) { return value ? "true" : "false"; }
}
UnionLoop::UnionLoop(int64_t id, Ptr anchor, Ptr recursion, std::optional<int32_t> limit, SetOperationOptions options)
    : UnionBase({std::move(anchor), std::move(recursion)}, options), id_(id), limit_(limit) {}
LogicalPlan::Ptr UnionLoop::copy_with_children(Children c) const { return std::make_shared<UnionLoop>(id_, c.at(0), c.at(1), limit_, options()); }
LogicalPlan::Ptr UnionLoop::copy_with_expressions(Expressions e) const { no_expressions(e); return copy_with_children(children()); }
bool UnionLoop::same_parameters(const LogicalPlan &p) const { const auto &o = static_cast<const UnionLoop &>(p); return id_ == o.id_ && limit_ == o.limit_; }
size_t UnionLoop::parameter_hash() const { size_t hash = std::hash<int64_t>{}(id_); add_hash(hash, bool(limit_)); if (limit_) add_hash(hash, std::hash<int32_t>{}(*limit_)); return hash; }
std::string UnionLoop::arg_string(size_t) const { return std::to_string(id_) + (limit_ ? ", limit=" + std::to_string(*limit_) : ""); }
UnionLoop::JsonFields UnionLoop::json_fields() const { return {{"id", std::to_string(id_)}, {"limit", limit_ ? std::to_string(*limit_) : "null"}}; }
UnionLoopRef::UnionLoopRef(int64_t id, Attributes output, bool accumulated) : loop_id_(id), output_(std::move(output)), accumulated_(accumulated) {
    for (const auto &a : output_) if (!a) throw std::invalid_argument("null UnionLoopRef attribute");
}
LogicalPlan::Ptr UnionLoopRef::new_instance() const {
    Attributes attrs; for (const auto &a : output_) attrs.push_back(std::dynamic_pointer_cast<const Attribute>(a->new_instance()));
    return std::make_shared<UnionLoopRef>(loop_id_, std::move(attrs), accumulated_);
}
Statistics UnionLoopRef::compute_stats(const StatisticsOptions &o) const { return Statistics(o.default_size_in_bytes); }
LogicalPlan::Ptr UnionLoopRef::copy_with_children(Children c) const { no_children(c); return std::make_shared<UnionLoopRef>(loop_id_, output_, accumulated_); }
LogicalPlan::Ptr UnionLoopRef::copy_with_expressions(Expressions e) const { return std::make_shared<UnionLoopRef>(loop_id_, as_attributes(e, output_.size()), accumulated_); }
bool UnionLoopRef::same_parameters(const LogicalPlan &p) const { const auto &o = static_cast<const UnionLoopRef &>(p); return loop_id_ == o.loop_id_ && accumulated_ == o.accumulated_ && equal_expressions(expression_arguments(), o.expression_arguments()); }
size_t UnionLoopRef::parameter_hash() const { size_t hash = hash_attributes(output_); add_hash(hash, std::hash<int64_t>{}(loop_id_)); add_hash(hash, accumulated_); return hash; }
std::string UnionLoopRef::arg_string(size_t) const { return std::to_string(loop_id_) + ", accumulated=" + boolean(accumulated_); }
std::string UnionLoopRef::verbose_string_with_operator_id(size_t) const {
    std::string output = output_.empty() ? "Output: [" : "Output [" + std::to_string(output_.size()) + "]: [";
    for (size_t i = 0; i < output_.size(); ++i) { if (i) output += ", "; output += output_[i]->simple_string(); }
    return "\n" + formatted_node_name() + "\nLoop id: " + std::to_string(loop_id_) + "\n" + output + "]\nAccumulated: " + boolean(accumulated_) + "\n";
}
UnionLoopRef::JsonFields UnionLoopRef::json_fields() const { return {{"loopId", std::to_string(loop_id_)}, {"output", attributes_json(output_)}, {"accumulated", boolean(accumulated_)}}; }
CTERelationDef::CTERelationDef(Ptr child, int64_t id, std::optional<OriginalPlanWithPredicates> original, bool subquery)
    : UnaryNode(std::move(child)), id_(id), original_(std::move(original)), under_subquery_(subquery) {
    if (original_) { if (!original_->first) throw std::invalid_argument("null CTE original plan"); for (const auto &e : original_->second) if (!e) throw std::invalid_argument("null CTE original predicate"); }
}
int64_t CTERelationDef::new_id() { static std::atomic<uint64_t> next{0}; return static_cast<int64_t>(next.fetch_add(1, std::memory_order_relaxed)); }
bool CTERelationDef::has_self_reference_as_cte_ref() const {
    std::call_once(cte_once_, [&] { self_cte_ = child()->exists([&](const Ptr &p) { const auto *r = dynamic_cast<const CTERelationRef *>(p.get()); return r && r->cte_id() == id_ && r->recursive(); }); }); return self_cte_;
}
bool CTERelationDef::has_self_reference_as_union_loop_ref() const {
    std::call_once(loop_once_, [&] { self_loop_ = child()->exists([&](const Ptr &p) { const auto *r = dynamic_cast<const UnionLoopRef *>(p.get()); return r && r->loop_id() == id_; }); }); return self_loop_;
}
LogicalPlan::Ptr CTERelationDef::copy_with_children(Children c) const { return std::make_shared<CTERelationDef>(c.at(0), id_, original_, under_subquery_); }
LogicalPlan::Ptr CTERelationDef::copy_with_expressions(Expressions e) const { no_expressions(e); return copy_with_children(children()); }
bool CTERelationDef::same_parameters(const LogicalPlan &p) const {
    const auto &o = static_cast<const CTERelationDef &>(p);
    if (id_ != o.id_ || under_subquery_ != o.under_subquery_ || bool(original_) != bool(o.original_)) return false;
    return !original_ || (original_->first->fast_equals(*o.original_->first) && equal_expressions(original_->second, o.original_->second));
}
size_t CTERelationDef::parameter_hash() const {
    size_t hash = std::hash<int64_t>{}(id_); add_hash(hash, under_subquery_); add_hash(hash, bool(original_));
    if (original_) { add_hash(hash, original_->first->hash_code()); for (const auto &e : original_->second) add_hash(hash, e->hash_code()); } return hash;
}
std::string CTERelationDef::arg_string(size_t) const { return std::to_string(id_) + ", underSubquery=" + boolean(under_subquery_); }
CTERelationDef::JsonFields CTERelationDef::json_fields() const {
    std::string original = "null";
    if (original_) { original = "[" + original_->first->to_json() + ",["; for (size_t i = 0; i < original_->second.size(); ++i) { if (i) original += ','; original += original_->second[i]->to_json(); } original += "]]"; }
    return {{"id", std::to_string(id_)}, {"originalPlanWithPredicates", original}, {"underSubquery", boolean(under_subquery_)}};
}
CTERelationRef::CTERelationRef(int64_t id, bool resolved, Attributes output, bool streaming, std::optional<Statistics> stats, bool recursive)
    : cte_id_(id), resolved_(resolved), output_(std::move(output)), streaming_(streaming), stats_(std::move(stats)), recursive_(recursive) {
    for (const auto &a : output_) if (!a) throw std::invalid_argument("null CTERelationRef attribute");
}
LogicalPlan::Ptr CTERelationRef::new_instance() const {
    AttributeMap<AttributePtr>::Entries entries;
    for (const auto &a : output_) entries.emplace_back(a, std::dynamic_pointer_cast<const Attribute>(a->new_instance()));
    const AttributeMap<AttributePtr> map(std::move(entries)); Attributes attrs;
    for (const auto &a : output_) attrs.push_back(*map.get(*a));
    return std::make_shared<CTERelationRef>(cte_id_, resolved_, std::move(attrs), streaming_, stats_, recursive_);
}
std::shared_ptr<const CTERelationRef> CTERelationRef::with_new_stats(std::optional<Statistics> stats) const { return std::make_shared<CTERelationRef>(cte_id_, resolved_, output_, streaming_, std::move(stats), recursive_); }
Statistics CTERelationRef::compute_stats(const StatisticsOptions &o) const { return stats_ ? *stats_ : Statistics(o.default_size_in_bytes); }
LogicalPlan::Ptr CTERelationRef::copy_with_children(Children c) const { no_children(c); return std::make_shared<CTERelationRef>(cte_id_, resolved_, output_, streaming_, stats_, recursive_); }
LogicalPlan::Ptr CTERelationRef::copy_with_expressions(Expressions e) const { return std::make_shared<CTERelationRef>(cte_id_, resolved_, as_attributes(e, output_.size()), streaming_, stats_, recursive_); }
bool CTERelationRef::same_parameters(const LogicalPlan &p) const {
    const auto &o = static_cast<const CTERelationRef &>(p); return cte_id_ == o.cte_id_ && resolved_ == o.resolved_ && streaming_ == o.streaming_ && recursive_ == o.recursive_ && stats_ == o.stats_ && equal_expressions(expression_arguments(), o.expression_arguments());
}
size_t CTERelationRef::parameter_hash() const {
    size_t hash = hash_attributes(output_); add_hash(hash, std::hash<int64_t>{}(cte_id_)); add_hash(hash, resolved_); add_hash(hash, streaming_); add_hash(hash, recursive_); add_hash(hash, bool(stats_));
    // Statistics equality remains complete, including column stats. Coarse
    // buckets are safe; statistics are metadata, never row encodings.
    if (stats_) add_hash(hash, std::hash<std::string>{}(stats_->size_in_bytes.str())); return hash;
}
std::string CTERelationRef::arg_string(size_t) const { return std::to_string(cte_id_) + ", resolved=" + boolean(resolved_) + ", recursive=" + boolean(recursive_); }
CTERelationRef::JsonFields CTERelationRef::json_fields() const { return {{"cteId", std::to_string(cte_id_)}, {"resolved", boolean(resolved_)}, {"output", attributes_json(output_)}, {"isStreaming", boolean(streaming_)}, {"statsOpt", stats_ ? quote_json(stats_->to_string()) : "null"}, {"recursive", boolean(recursive_)}}; }
WithCTE::WithCTE(Ptr plan, Definitions defs) : children_([&] {
    if (!plan) throw std::invalid_argument("null WithCTE plan"); Children result;
    for (auto &def : defs) { if (!def) throw std::invalid_argument("null CTE definition"); result.push_back(std::move(def)); }
    result.push_back(std::move(plan)); return result;
}()) {}
WithCTE::Definitions WithCTE::cte_defs() const {
    Definitions defs; for (size_t i = 0; i + 1 < children_.size(); ++i) defs.push_back(std::static_pointer_cast<const CTERelationDef>(children_[i])); return defs;
}
std::shared_ptr<const WithCTE> WithCTE::with_new_plan(Ptr plan) const {
    auto next = children_; next.back() = std::move(plan); return std::dynamic_pointer_cast<const WithCTE>(with_new_children(std::move(next)));
}
LogicalPlan::Ptr WithCTE::copy_with_children(Children c) const {
    if (c.empty()) throw std::invalid_argument("WithCTE requires final plan"); Definitions defs;
    for (size_t i = 0; i + 1 < c.size(); ++i) { auto def = std::dynamic_pointer_cast<const CTERelationDef>(c[i]); if (!def) throw std::invalid_argument("WithCTE child must be CTERelationDef"); defs.push_back(std::move(def)); }
    return std::make_shared<WithCTE>(c.back(), std::move(defs));
}
LogicalPlan::Ptr WithCTE::copy_with_expressions(Expressions e) const { no_expressions(e); return std::make_shared<WithCTE>(plan(), cte_defs()); }
UnresolvedWith::UnresolvedWith(Ptr child, Relations relations, bool recursion) : UnaryNode(std::move(child)), relations_(std::move(relations)), allow_recursion_(recursion) {
    for (const auto &r : relations_) if (!r.second) throw std::invalid_argument("null unresolved CTE relation");
}
std::vector<AnyTreeNode::AnyPtr> UnresolvedWith::inner_children() const { std::vector<AnyPtr> result; for (const auto &r : relations_) result.push_back(r.second); return result; }
LogicalPlan::Ptr UnresolvedWith::copy_with_children(Children c) const { return std::make_shared<UnresolvedWith>(c.at(0), relations_, allow_recursion_); }
LogicalPlan::Ptr UnresolvedWith::copy_with_expressions(Expressions e) const { no_expressions(e); return copy_with_children(children()); }
bool UnresolvedWith::same_parameters(const LogicalPlan &p) const {
    const auto &o = static_cast<const UnresolvedWith &>(p); if (allow_recursion_ != o.allow_recursion_ || relations_.size() != o.relations_.size()) return false;
    for (size_t i = 0; i < relations_.size(); ++i) if (relations_[i].first != o.relations_[i].first || !relations_[i].second->fast_equals(*o.relations_[i].second)) return false; return true;
}
size_t UnresolvedWith::parameter_hash() const { size_t hash = allow_recursion_; for (const auto &r : relations_) { add_hash(hash, std::hash<std::string>{}(r.first)); add_hash(hash, r.second->hash_code()); } return hash; }
std::string UnresolvedWith::arg_string(size_t max_fields) const {
    std::string result = "["; for (size_t i = 0; i < relations_.size() && i < max_fields; ++i) { if (i) result += ", "; result += relations_[i].first; }
    if (relations_.size() > max_fields) result += "..."; return result + ']';
}
std::string UnresolvedWith::simple_string(size_t max_fields) const { return "CTE " + arg_string(max_fields); }
UnresolvedWith::JsonFields UnresolvedWith::json_fields() const {
    std::string relations = "["; for (size_t i = 0; i < relations_.size(); ++i) { if (i) relations += ','; relations += '[' + quote_json(relations_[i].first) + ',' + relations_[i].second->to_json() + ']'; }
    return {{"cteRelations", relations + ']'}, {"allowRecursion", boolean(allow_recursion_)}};
}
} // namespace cspark::catalyst
