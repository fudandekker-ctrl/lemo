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
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
namespace lemo::catalyst {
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
    auto access = CurrentAccess::get();
    LogicalPlan::Attributes attrs;
    for (const auto &expression : expressions) {
        auto a = access.cast<const Attribute>(expression);
        if (!a) throw std::invalid_argument("CTE output requires Attribute");
        attrs.push_back(std::move(a));
    }
    return attrs;
}
std::vector<cppgc::Member<const Attribute>> store_attributes(PlanningOwnerAccess &access,
        const LogicalPlan::Attributes &attributes) {
    std::vector<cppgc::Member<const Attribute>> stored;
    stored.reserve(attributes.size());
    for (const auto &attribute : attributes) stored.push_back(access.member(attribute));
    return stored;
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
std::string expressions_code(const LogicalPlan::Expressions &expressions) {
    std::string result = "[";
    for (const auto &expression : expressions) { if (result.size() > 1) result += ','; result += expression->as_code(); }
    return result + ']';
}
std::string attributes_code(const LogicalPlan::Attributes &attributes) {
    return expressions_code({attributes.begin(), attributes.end()});
}
const char *boolean(bool value) { return value ? "true" : "false"; }
}
UnionLoop::GCArgs UnionLoop::prepare(PlanningOwnerAccess &access, int64_t id, Ptr anchor, Ptr recursion,
        std::optional<int32_t> limit, SetOperationOptions options) {
    Children raw_children{std::move(anchor), std::move(recursion)};
    auto origin = capture_origin();
    auto children = UnionBase::prepare_children(access, std::move(raw_children));
    return {std::move(origin), std::move(children), options, {id, limit}};
}
UnionLoop::UnionLoop(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnionBase(access, std::move(args.origin), std::move(args.children), args.options), fields_(std::move(args.fields)) {}
LogicalPlan::Ptr UnionLoop::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    return NodeFactory<UnionLoop>::make(access, id(), children.at(0), children.at(1), limit(), options());
}
LogicalPlan::Ptr UnionLoop::copy_with_expressions(Expressions e) const { no_expressions(e); return copy_with_children({anchor(), recursion()}); }
bool UnionLoop::same_parameters(const LogicalPlan &p) const { const auto &o = static_cast<const UnionLoop &>(p); return id() == o.id() && limit() == o.limit(); }
size_t UnionLoop::parameter_hash() const { size_t hash = std::hash<int64_t>{}(id()); add_hash(hash, bool(limit())); if (limit()) add_hash(hash, std::hash<int32_t>{}(*limit())); return hash; }
std::string UnionLoop::arg_string(int32_t) const { return std::to_string(id()) + (limit() ? ", limit=" + std::to_string(*limit()) : ""); }
std::string UnionLoop::code_arguments() const { return std::to_string(id()) + ',' + anchor()->as_code() + ',' + recursion()->as_code() + ',' + (limit() ? std::to_string(*limit()) : "None"); }
UnionLoop::JsonFields UnionLoop::json_fields() const { return {{"id", std::to_string(id())}, {"anchor", anchor()->to_json()}, {"recursion", recursion()->to_json()}, {"limit", limit() ? std::to_string(*limit()) : "null"}}; }
UnionLoopRef::GCArgs UnionLoopRef::prepare(PlanningOwnerAccess &access, int64_t id, Attributes output, bool accumulated) {
    auto origin = capture_origin();
    auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
    for (const auto &a : output) if (!a) throw std::invalid_argument("null UnionLoopRef attribute");
    return {std::move(origin), std::move(children), {id, store_attributes(access, output), accumulated}};
}
UnionLoopRef::UnionLoopRef(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
LogicalPlan::Attributes UnionLoopRef::output() const {
    auto access = CurrentAccess::get();
    return FieldRead<StoredOutput>::read(access, fields_.get<1>());
}
LogicalPlan::Ptr UnionLoopRef::new_instance() const {
    auto access = CurrentAccess::get();
    Attributes attrs;
    for (const auto &a : output()) attrs.push_back(access.cast<const Attribute>(a->new_instance()));
    return NodeFactory<UnionLoopRef>::make(access, loop_id(), std::move(attrs), accumulated());
}
Statistics UnionLoopRef::compute_stats(const StatisticsOptions &o) const { return Statistics(o.default_size_in_bytes); }
LogicalPlan::Ptr UnionLoopRef::copy_with_children(Children children) const {
    no_children(children);
    auto access = CurrentAccess::get();
    return NodeFactory<UnionLoopRef>::make(access, loop_id(), output(), accumulated());
}
LogicalPlan::Ptr UnionLoopRef::copy_with_expressions(Expressions expressions) const {
    auto access = CurrentAccess::get();
    return NodeFactory<UnionLoopRef>::make(access, loop_id(), as_attributes(expressions, fields_.get<1>().size()), accumulated());
}
bool UnionLoopRef::same_parameters(const LogicalPlan &p) const { const auto &o = static_cast<const UnionLoopRef &>(p); return loop_id() == o.loop_id() && accumulated() == o.accumulated() && equal_expressions(expression_arguments(), o.expression_arguments()); }
size_t UnionLoopRef::parameter_hash() const { size_t hash = hash_attributes(output()); add_hash(hash, std::hash<int64_t>{}(loop_id())); add_hash(hash, accumulated()); return hash; }
std::string UnionLoopRef::arg_string(int32_t) const { return std::to_string(loop_id()) + ", accumulated=" + boolean(accumulated()); }
std::string UnionLoopRef::verbose_string_with_operator_id(int32_t) const {
    const auto attributes = output();
    std::string output = attributes.empty() ? "Output: [" : "Output [" + std::to_string(attributes.size()) + "]: [";
    for (size_t i = 0; i < attributes.size(); ++i) { if (i) output += ", "; output += attributes[i]->simple_string(); }
    return "\n" + formatted_node_name() + "\nLoop id: " + std::to_string(loop_id()) + "\n" + output + "]\nAccumulated: " + boolean(accumulated()) + "\n";
}
std::string UnionLoopRef::code_arguments() const {
    return std::to_string(loop_id()) + ',' + attributes_code(output()) + ',' + boolean(accumulated());
}
UnionLoopRef::JsonFields UnionLoopRef::json_fields() const { return {{"loopId", std::to_string(loop_id())}, {"output", attributes_json(output())}, {"accumulated", boolean(accumulated())}}; }
CTERelationDef::GCArgs CTERelationDef::prepare(PlanningOwnerAccess &access, Ptr child, int64_t id,
        std::optional<OriginalPlanWithPredicates> original, bool subquery, bool materialized) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    if (original) {
        if (!original->first) throw std::invalid_argument("null CTE original plan");
        for (const auto &e : original->second) if (!e) throw std::invalid_argument("null CTE original predicate");
    }
    std::optional<StoredOriginal> stored;
    if (original) {
        std::vector<cppgc::Member<const Expression>> predicates;
        predicates.reserve(original->second.size());
        for (const auto &e : original->second) predicates.push_back(access.member(e));
        stored.emplace(access.member(original->first), std::move(predicates));
    }
    return {std::move(origin), std::move(children), {id, std::move(stored), subquery, materialized}};
}
CTERelationDef::CTERelationDef(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)),
      self_reference_cache_(std::tuple<std::optional<bool>, std::optional<bool>>{}) {}
std::optional<CTERelationDef::OriginalPlanWithPredicates> CTERelationDef::original_plan_with_predicates() const {
    auto access = CurrentAccess::get();
    return FieldRead<std::optional<StoredOriginal>>::read(access, fields_.get<1>());
}
int64_t CTERelationDef::new_id() { static std::atomic<uint64_t> next{0}; return static_cast<int64_t>(next.fetch_add(1, std::memory_order_relaxed)); }
bool CTERelationDef::has_self_reference_as_cte_ref() const {
    auto &cached = self_reference_cache_.get<0>();
    if (!cached) {
        auto access = CurrentAccess::get();
        const bool result = child()->exists([&](const Ptr &p) {
            auto reference = access.cast<const CTERelationRef>(p);
            return reference && reference->cte_id() == id() && reference->recursive();
        });
        cached.emplace(result);
    }
    return *cached;
}
bool CTERelationDef::has_self_reference_as_union_loop_ref() const {
    auto &cached = self_reference_cache_.get<1>();
    if (!cached) {
        auto access = CurrentAccess::get();
        const bool result = child()->exists([&](const Ptr &p) {
            auto reference = access.cast<const UnionLoopRef>(p);
            return reference && reference->loop_id() == id();
        });
        cached.emplace(result);
    }
    return *cached;
}
LogicalPlan::Ptr CTERelationDef::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    return NodeFactory<CTERelationDef>::make(access, children.at(0), id(), original_plan_with_predicates(), under_subquery(), materialized());
}
LogicalPlan::Ptr CTERelationDef::copy_with_expressions(Expressions e) const { no_expressions(e); return copy_with_children({child()}); }
bool CTERelationDef::same_parameters(const LogicalPlan &p) const {
    const auto &other = static_cast<const CTERelationDef &>(p);
    if (id() != other.id() || under_subquery() != other.under_subquery() || materialized() != other.materialized() ||
            bool(fields_.get<1>()) != bool(other.fields_.get<1>())) return false;
    const auto original = original_plan_with_predicates(), other_original = other.original_plan_with_predicates();
    return !original || (original->first->fast_equals(*other_original->first) && equal_expressions(original->second, other_original->second));
}
size_t CTERelationDef::parameter_hash() const {
    const auto original = original_plan_with_predicates();
    size_t hash = std::hash<int64_t>{}(id()); add_hash(hash, under_subquery()); add_hash(hash, materialized()); add_hash(hash, bool(original));
    if (original) { add_hash(hash, original->first->hash_code()); for (const auto &e : original->second) add_hash(hash, e->hash_code()); } return hash;
}
std::string CTERelationDef::arg_string(int32_t) const { return std::to_string(id()) + ", underSubquery=" + boolean(under_subquery()) + ", materialized=" + boolean(materialized()); }
std::string CTERelationDef::code_arguments() const {
    const auto original = original_plan_with_predicates();
    const auto original_code = original ? '[' + original->first->as_code() + ',' + expressions_code(original->second) + ']' : "null";
    return child()->as_code() + ',' + std::to_string(id()) + ',' + original_code + ',' + boolean(under_subquery()) + ',' + boolean(materialized());
}
CTERelationDef::JsonFields CTERelationDef::json_fields() const {
    const auto value = original_plan_with_predicates();
    std::string original = "null";
    if (value) { original = "[" + value->first->to_json() + ",["; for (size_t i = 0; i < value->second.size(); ++i) { if (i) original += ','; original += value->second[i]->to_json(); } original += "]]"; }
    return {{"id", std::to_string(id())}, {"originalPlanWithPredicates", original}, {"underSubquery", boolean(under_subquery())}, {"materialized", boolean(materialized())}};
}
CTERelationRef::GCArgs CTERelationRef::prepare(PlanningOwnerAccess &access, int64_t id, bool resolved,
        Attributes output, bool streaming, std::optional<Statistics> stats, bool recursive) {
    auto origin = capture_origin();
    auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
    for (const auto &a : output) if (!a) throw std::invalid_argument("null CTERelationRef attribute");
    std::optional<StatisticsStored> stored_stats;
    if (stats) stored_stats.emplace(FieldCodec<Statistics>::store(access, std::move(*stats)));
    return {std::move(origin), std::move(children),
        {id, resolved, store_attributes(access, output), streaming, std::move(stored_stats), recursive}};
}
CTERelationRef::CTERelationRef(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
LogicalPlan::Attributes CTERelationRef::output() const {
    auto access = CurrentAccess::get();
    return FieldRead<StoredOutput>::read(access, fields_.get<2>());
}
std::optional<Statistics> CTERelationRef::stats_opt() const {
    auto access = CurrentAccess::get();
    return FieldRead<std::optional<StatisticsStored>>::read(access, fields_.get<4>());
}
LogicalPlan::Ptr CTERelationRef::new_instance() const {
    auto access = CurrentAccess::get();
    const auto old_output = output();
    AttributeMap<AttributePtr>::Entries entries;
    for (const auto &a : old_output) entries.emplace_back(a, access.cast<const Attribute>(a->new_instance()));
    const AttributeMap<AttributePtr> map(std::move(entries)); Attributes attrs;
    for (const auto &a : old_output) attrs.push_back(*map.get(*a));
    return NodeFactory<CTERelationRef>::make(access, cte_id(), resolved(), std::move(attrs), is_streaming(), stats_opt(), recursive());
}
PlanningBorrow<const CTERelationRef> CTERelationRef::with_new_stats(std::optional<Statistics> stats) const {
    auto access = CurrentAccess::get();
    return NodeFactory<CTERelationRef>::make(access, cte_id(), resolved(), output(), is_streaming(), std::move(stats), recursive());
}
Statistics CTERelationRef::compute_stats(const StatisticsOptions &options) const { auto stats = stats_opt(); return stats ? *stats : Statistics(options.default_size_in_bytes); }
LogicalPlan::Ptr CTERelationRef::copy_with_children(Children children) const {
    no_children(children);
    auto access = CurrentAccess::get();
    return NodeFactory<CTERelationRef>::make(access, cte_id(), resolved(), output(), is_streaming(), stats_opt(), recursive());
}
LogicalPlan::Ptr CTERelationRef::copy_with_expressions(Expressions expressions) const {
    auto access = CurrentAccess::get();
    return NodeFactory<CTERelationRef>::make(access, cte_id(), resolved(), as_attributes(expressions, fields_.get<2>().size()), is_streaming(), stats_opt(), recursive());
}
bool CTERelationRef::same_parameters(const LogicalPlan &p) const {
    const auto &other = static_cast<const CTERelationRef &>(p);
    return cte_id() == other.cte_id() && resolved() == other.resolved() && is_streaming() == other.is_streaming() &&
        recursive() == other.recursive() && stats_opt() == other.stats_opt() && equal_expressions(expression_arguments(), other.expression_arguments());
}
size_t CTERelationRef::parameter_hash() const {
    const auto stats = stats_opt();
    size_t hash = hash_attributes(output()); add_hash(hash, std::hash<int64_t>{}(cte_id())); add_hash(hash, resolved()); add_hash(hash, is_streaming()); add_hash(hash, recursive()); add_hash(hash, bool(stats));
    // Keep the original complete equality and safe coarse hash bucket.
    if (stats) add_hash(hash, std::hash<std::string>{}(stats->size_in_bytes.str())); return hash;
}
std::string CTERelationRef::arg_string(int32_t) const { return std::to_string(cte_id()) + ", resolved=" + boolean(resolved()) + ", recursive=" + boolean(recursive()); }
std::string CTERelationRef::code_arguments() const {
    const auto stats = stats_opt();
    return std::to_string(cte_id()) + ',' + boolean(resolved()) + ',' + attributes_code(output()) + ',' + boolean(is_streaming()) + ',' +
        (stats ? stats->to_string() : "null") + ',' + boolean(recursive());
}
CTERelationRef::JsonFields CTERelationRef::json_fields() const {
    const auto stats = stats_opt();
    return {{"cteId", std::to_string(cte_id())}, {"resolved", boolean(resolved())}, {"output", attributes_json(output())}, {"isStreaming", boolean(is_streaming())}, {"statsOpt", stats ? quote_json(stats->to_string()) : "null"}, {"recursive", boolean(recursive())}};
}
WithCTE::GCArgs WithCTE::prepare(PlanningOwnerAccess &access, Ptr plan, Definitions definitions) {
    auto origin = capture_origin();
    if (!plan) throw std::invalid_argument("null WithCTE plan");
    StoredChildren children;
    for (const auto &definition : definitions) {
        if (!definition) throw std::invalid_argument("null CTE definition");
        children.push_back(access.member(Ptr(definition)));
    }
    children.push_back(access.member(plan));
    return {std::move(origin), {std::move(children)}};
}
WithCTE::WithCTE(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LogicalPlan(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
WithCTE::Definitions WithCTE::cte_defs() const {
    auto access = CurrentAccess::get();
    const auto actual_children = children();
    Definitions definitions;
    for (size_t i = 0; i + 1 < actual_children.size(); ++i)
        definitions.push_back(access.cast<const CTERelationDef>(actual_children[i]));
    return definitions;
}
PlanningBorrow<const WithCTE> WithCTE::with_new_plan(Ptr plan) const {
    auto access = CurrentAccess::get();
    const auto actual_children = children();
    Children next(actual_children.begin(), actual_children.end());
    next.back() = std::move(plan);
    return access.cast<const WithCTE>(with_new_children(std::move(next)));
}
LogicalPlan::Ptr WithCTE::copy_with_children(Children children) const {
    if (children.empty()) throw std::invalid_argument("WithCTE requires final plan");
    auto access = CurrentAccess::get();
    Definitions definitions;
    for (size_t i = 0; i + 1 < children.size(); ++i) {
        auto definition = access.cast<const CTERelationDef>(children[i]);
        if (!definition) throw std::invalid_argument("WithCTE child must be CTERelationDef");
        definitions.push_back(std::move(definition));
    }
    return NodeFactory<WithCTE>::make(access, children.back(), std::move(definitions));
}
LogicalPlan::Ptr WithCTE::copy_with_expressions(Expressions expressions) const {
    no_expressions(expressions);
    auto access = CurrentAccess::get();
    return NodeFactory<WithCTE>::make(access, plan(), cte_defs());
}
std::string WithCTE::code_arguments() const {
    std::string definitions = "[";
    for (const auto &definition : cte_defs()) { if (definitions.size() > 1) definitions += ','; definitions += definition->as_code(); }
    return plan()->as_code() + ',' + definitions + ']';
}
WithCTE::JsonFields WithCTE::json_fields() const {
    const auto actual = children();
    const auto first_index = [&](const Ptr &field) {
        for (size_t i = 0; i < actual.size(); ++i)
            if (actual[i]->fast_equals(*field)) return std::to_string(i);
        throw std::logic_error("WithCTE Product field is not an ordinary child");
    };
    std::string indices = "[";
    for (const auto &definition : cte_defs()) { if (indices.size() > 1) indices += ','; indices += first_index(definition); }
    return {{"plan", first_index(plan())}, {"cteDefs", indices + ']'}};
}
UnresolvedWith::GCArgs UnresolvedWith::prepare(PlanningOwnerAccess &access, Ptr child, Relations relations, bool recursion) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    for (const auto &relation : relations) if (!relation.second) throw std::invalid_argument("null unresolved CTE relation");
    StoredRelations stored;
    stored.reserve(relations.size());
    for (auto &relation : relations) stored.emplace_back(std::move(relation.first), access.member(relation.second));
    return {std::move(origin), std::move(children), {std::move(stored), recursion}};
}
UnresolvedWith::UnresolvedWith(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
UnresolvedWith::Relations UnresolvedWith::cte_relations() const {
    auto access = CurrentAccess::get();
    return FieldRead<StoredRelations>::read(access, fields_.get<0>());
}
std::vector<AnyTreeNode::AnyPtr> UnresolvedWith::inner_children() const {
    std::vector<AnyPtr> result;
    for (const auto &relation : cte_relations()) result.push_back(relation.second);
    return result;
}
LogicalPlan::Ptr UnresolvedWith::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    return NodeFactory<UnresolvedWith>::make(access, children.at(0), cte_relations(), allow_recursion());
}
LogicalPlan::Ptr UnresolvedWith::copy_with_expressions(Expressions e) const { no_expressions(e); return copy_with_children({child()}); }
bool UnresolvedWith::same_parameters(const LogicalPlan &p) const {
    const auto &other = static_cast<const UnresolvedWith &>(p);
    if (allow_recursion() != other.allow_recursion() || fields_.get<0>().size() != other.fields_.get<0>().size()) return false;
    const auto relations = cte_relations(), other_relations = other.cte_relations();
    for (size_t i = 0; i < relations.size(); ++i)
        if (relations[i].first != other_relations[i].first || !relations[i].second->fast_equals(*other_relations[i].second)) return false;
    return true;
}
size_t UnresolvedWith::parameter_hash() const { size_t hash = allow_recursion(); for (const auto &r : cte_relations()) { add_hash(hash, std::hash<std::string>{}(r.first)); add_hash(hash, r.second->hash_code()); } return hash; }
std::string UnresolvedWith::arg_string(int32_t max_fields) const {
    const auto relations = cte_relations();
    std::string result = "["; for (size_t i = 0; i < relations.size() && i < lemo::catalyst::diagnostic_field_count(max_fields); ++i) { if (i) result += ", "; result += relations[i].first; }
    if (relations.size() > lemo::catalyst::diagnostic_field_count(max_fields)) result += "..."; return result + ']';
}
std::string UnresolvedWith::simple_string(int32_t max_fields) const { return "CTE " + arg_string(max_fields); }
std::string UnresolvedWith::code_arguments() const {
    std::string relations = "[";
    for (const auto &relation : cte_relations()) {
        if (relations.size() > 1) relations += ',';
        relations += '[' + quote_json(relation.first) + ',' + relation.second->as_code() + ']';
    }
    return child()->as_code() + ',' + relations + "]," + boolean(allow_recursion());
}
UnresolvedWith::JsonFields UnresolvedWith::json_fields() const {
    const auto values = cte_relations();
    std::string relations = "["; for (size_t i = 0; i < values.size(); ++i) { if (i) relations += ','; relations += '[' + quote_json(values[i].first) + ',' + values[i].second->to_json() + ']'; }
    return {{"cteRelations", relations + ']'}, {"allowRecursion", boolean(allow_recursion())}};
}
} // namespace lemo::catalyst
