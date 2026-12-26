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
#include "lemo/catalyst/optimizer/cost_based_join_reorder.hpp"
#include "lemo/catalyst/optimizer/join_reorder_trace.hpp"
#include "lemo/catalyst/plans/logical/stats_estimation/join_estimation.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include <algorithm>
#include <unordered_set>
#include <cmath>
#include <chrono>
#include <list>
#include <unordered_map>

namespace lemo::catalyst {
namespace {
JoinItemIds united(const JoinItemIds &left, const JoinItemIds &right) {
    auto result = left; result.insert(right.begin(), right.end()); return result;
}
bool subset(const JoinItemIds &left, const JoinItemIds &right) {
    return std::includes(right.begin(), right.end(), left.begin(), left.end());
}
bool overlaps(const JoinItemIds &left, const JoinItemIds &right) {
    for (auto id : left) if (right.count(id)) return true;
    return false;
}
AttributeSet attribute_set(const LogicalPlan::Attributes &attributes) {
    return AttributeSet::from_expressions(Expression::Children(attributes.begin(), attributes.end()));
}
bool same_sequence(const Project::ProjectList &fields, const LogicalPlan::Attributes &output) {
    if (fields.size() != output.size()) return false;
    for (size_t i = 0; i < fields.size(); ++i) if (!fields[i]->fast_equals(*output[i])) return false;
    return true;
}
bool same_output(const LogicalPlan::Ptr &plan, const LogicalPlan::Attributes &output) {
    const auto actual = plan->output();
    if (actual.size() != output.size()) return false;
    for (size_t i = 0; i < actual.size(); ++i) if (!actual[i]->semantic_equals(*output[i])) return false;
    return true;
}
const Join *joinable(const LogicalPlan::Ptr &plan) {
    const auto *join = dynamic_cast<const Join *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    return join && dynamic_cast<const InnerLike *>([&] { const auto planning_checked_borrow = join->join_type(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && join->condition() &&
        join->hint() == JoinHint::NONE ? join : nullptr;
}
bool attributes_only(const Project &project) {
    return [&] { const auto planning_range_0 = project.project_list(); return std::all_of(planning_range_0.begin(), planning_range_0.end(),
        [](const auto &field) { return dynamic_cast<const Attribute *>([&] { const auto planning_checked_borrow = field; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); }); }();
}
// Follow exactly the same boundaries as extract_inner_joins. DP reuses
// the input nodes, including opaque inputs with their own joins.
const Join *region_join(const LogicalPlan::Ptr &plan) {
    if (const auto project = CurrentAccess::get().cast<const Project>(plan);
        project && attributes_only(*project)) return joinable(project->child());
    return joinable(plan);
}

// A lookup has an independent attachment only if it can still join the
// earlier subtree without any inputs attached after that subtree.
bool attached_to(const Join &join, const LogicalPlan::Ptr &input, const LogicalPlan::Ptr &subtree) {
    const auto available = input->output_set().united(subtree->output_set());
    for (const auto &condition : PredicateHelper::split_conjunctive_predicates(*join.condition())) {
        const auto refs = condition->references();
        if (refs.subset_of(available) && !refs.intersect(input->output_set()).empty() &&
            !refs.intersect(subtree->output_set()).empty()) return true;
    }
    return false;
}

const Join *attachment(const LogicalPlan::Ptr &tree, const LogicalPlan::Ptr &input) {
    const auto *join = region_join(tree);
    if (!join || join->left() == input || join->right() == input) return join;
    if (const auto *found = attachment(join->left(), input)) return found;
    return attachment(join->right(), input);
}

// Was this input attached to the existing tree by a predicate independent
// of its proposed partner? A chain A-B-C has no such edge for C without B.
bool attached_to_rest(const Join &join, const LogicalPlan::Ptr &input, const LogicalPlan::Ptr &partner) {
    for (const auto &condition : PredicateHelper::split_conjunctive_predicates(*join.condition())) {
        const auto refs = condition->references();
        if (!refs.intersect(input->output_set()).empty() && !refs.subset_of(input->output_set()) &&
            refs.intersect(partner->output_set()).empty()) return true;
    }
    return false;
}

// Only change the search when lookups on opposite sides of an original
// pair can supply a second key. Two lookups of the same side do not help
// constrain that pair, even if they are joined to each other.
bool crosses(const Expression::Ptr &condition, const AttributeSet &left, const AttributeSet &right) {
    auto access = CurrentAccess::get();
    const auto eq = access.cast<const EqualTo>(condition);
    if (!eq) return false;
    const auto x = access.cast<const AttributeReference>(eq->left());
    const auto y = access.cast<const AttributeReference>(eq->right());
    return x && y && ((left.contains(*x) && right.contains(*y)) || (left.contains(*y) && right.contains(*x)));
}

bool can_add_key(const LogicalPlan::Ptr &tree, const LogicalPlan::Ptr &subtree,
        const std::vector<LogicalPlan::Ptr> &items, const ExpressionSet &conditions) {
    const auto *pair = region_join(subtree);
    if (!pair) return false;
    const auto a = pair->left(), b = pair->right();
    if (region_join(a) || region_join(b))
        return can_add_key(tree, a, items, conditions) || can_add_key(tree, b, items, conditions);
    AttributeSet left, right;
    for (const auto &item : items) {
        if (item == a || item == b) continue;
        const auto *edge = attachment(tree, item);
        if (!edge) continue;
        const bool on_left = attached_to(*edge, item, a), on_right = attached_to(*edge, item, b);
        if (on_left == on_right) continue;
        auto &side = on_left ? left : right;
        side = side.united(item->output_set());
    }
    if (left.empty() || right.empty()) return false;
    for (const auto &condition : conditions.iterator())
        if (crosses(condition, left, right)) return true;
    return false;
}

enum class AttachmentCheck { Original, CommonSubtree, CompoundSubtree };

bool attached_later(const LogicalPlan::Ptr &tree, const LogicalPlan::Ptr &input,
        const LogicalPlan::Ptr &partner, AttachmentCheck check) {
    const auto *outer = attachment(tree, input);
    if (!outer) return false;
    const auto rest = outer->left() == input ? outer->right() : outer->left();
    const auto *inner = attachment(rest, partner);
    if (!inner) return false;
    if (check == AttachmentCheck::Original)
        return attached_to_rest(*outer, input, partner) && attached_to_rest(*inner, partner, input);
    const auto common = inner->left() == partner ? inner->right() : inner->left();
    // When common is a single input (a triangle), both choices may be
    // symmetric. Keep the original winner check instead of pruning both.
    return (check != AttachmentCheck::CompoundSubtree || region_join(common)) &&
        attached_to(*outer, input, common) && attached_to(*inner, partner, common);
}

bool unestimated_branch(const LogicalPlan::Ptr &before, const LogicalPlan::Ptr &after,
        const StatisticsOptions &options, AttachmentCheck check) {
    const auto *join = region_join(after);
    if (!join) return false;
    const auto left = join->left(), right = join->right();
    if (region_join(left) || region_join(right))
        return unestimated_branch(before, left, options, check) || unestimated_branch(before, right, options, check);
    return (attached_later(before, left, right, check) || attached_later(before, right, left, check)) &&
        !JoinEstimation::has_key_evidence(*join, options);
}

// Only reason about a chain of simple lookups. A selective dimension or an
// estimated edge may pay for the extra columns by reducing the input rows.
bool unfiltered_lookups(const LogicalPlan::Ptr &branch, const LogicalPlan::Ptr &input,
        const StarSchemaDetectionOptions &options) {
    if (branch == input) return true;
    const auto *join = region_join(branch);
    if (!join || JoinEstimation::has_key_evidence(*join, options.statistics)) return false;
    auto spine = join->left(), lookup = join->right();
    if (lookup == input || region_join(lookup)) std::swap(spine, lookup);
    if (region_join(lookup)) return false;
    auto access = CurrentAccess::get();
    const auto operation = NodeFactory<PhysicalOperation>::make(access, options.collapse_project)->unapply(lookup);
    if (!operation || !access.cast<const LeafNode>(operation->child)) return false;
    for (const auto &filter : operation->filters)
        if (!access.cast<const IsNotNull>(filter)) return false;
    return unfiltered_lookups(spine, input, options);
}

// Without key evidence the product of input row counts can dominate DP's
// byte cost. At the original cardinality, does the added payload outweigh
// even the entire opposite input? This is an estimate, not a bound.
bool excessive_width(const LogicalPlan::Ptr &input, const LogicalPlan::Ptr &branch,
        const LogicalPlan::Ptr &opposite, const StarSchemaDetectionOptions &options) {
    const auto added = branch->output_set().difference(input->output_set());
    if (added.empty()) return false;
    const auto removed = input->output_set().difference(branch->output_set());
    const auto base = input->stats(options.statistics);
    const auto other = opposite->stats(options.statistics);
    if (*base.row_count == 0 || *other.row_count == 0) return false;
    const BigInt growth = EstimationUtils::get_size_per_row(added.iterator(), branch->stats(options.statistics).attribute_stats)
        - EstimationUtils::get_size_per_row(removed.iterator(), base.attribute_stats);
    return growth > 0 && growth * *base.row_count >
        EstimationUtils::get_output_size(opposite->output(), *other.row_count, other.attribute_stats) &&
        unfiltered_lookups(branch, input, options);
}

// Find the point where two previously adjacent inputs meet again. Both
// sides must now be compound; ordinary chains and stars stay eligible.
bool widened_pair(const Join &original, const LogicalPlan::Ptr &after,
        const StarSchemaDetectionOptions &options) {
    const auto *join = region_join(after);
    if (!join) return false;
    const auto left = join->left(), right = join->right();
    auto a = original.left(), b = original.right();
    if (left == a || left == b || right == a || right == b) return false;
    const bool a_left = attachment(left, a), b_left = attachment(left, b);
    if (a_left == b_left) return widened_pair(original, a_left ? left : right, options);
    if (!a_left) std::swap(a, b);
    // A new equi-key supplied by the two lookups can reduce multiplicity
    // at this join. The payload-only comparison does not account for that.
    const auto added_left = left->output_set().difference(a->output_set());
    const auto added_right = right->output_set().difference(b->output_set());
    for (const auto &condition : PredicateHelper::split_conjunctive_predicates(*join->condition()))
        if (crosses(condition, added_left, added_right)) return false;
    return !JoinEstimation::has_key_evidence(original, options.statistics) &&
        (excessive_width(a, left, b, options) || excessive_width(b, right, a, options));
}

bool wide_unestimated_branch(const LogicalPlan::Ptr &before, const LogicalPlan::Ptr &after,
        const StarSchemaDetectionOptions &options) {
    const auto *join = region_join(before);
    if (!join) return false;
    if (!region_join(join->left()) && !region_join(join->right()))
        return widened_pair(*join, after, options);
    return wide_unestimated_branch(join->left(), after, options) ||
        wide_unestimated_branch(join->right(), after, options);
}
// DP retains the original item pointers. Compare ordered binary trees, ignoring
// the attribute projections inserted to prune columns or restore output order.
bool same_join_order(LogicalPlan::Ptr before, LogicalPlan::Ptr after) {
    if (before == after) return true;
    auto access = CurrentAccess::get();
    if (const auto p = access.cast<const Project>(before); p && attributes_only(*p) && joinable(p->child()))
        before = p->child();
    if (const auto p = access.cast<const Project>(after); p && attributes_only(*p) && joinable(p->child()))
        after = p->child();
    const auto *left = joinable(before);
    const auto *right = joinable(after);
    return left && right && same_join_order(left->left(), right->left()) &&
        same_join_order(left->right(), right->right());
}

struct RegionTrace {
    JoinReorderTrace::Observer observer = JoinReorderTrace::observer();
    JoinReorderTrace record;
    std::unordered_set<ExprId, ExprIdHash> counted_columns;
    bool complete = true;

    ~RegionTrace() { if (observer) observer(record); }

    void observe_columns(const Statistics &stats) noexcept {
        if (!complete) return;
        try {
            for (const auto &[column, facts] : stats.attribute_stats.iterator())
                if (facts.has_count_stats()) counted_columns.insert(column->expr_id());
        } catch (...) { complete = false; }
    }

    void observe_result(const ExpressionSet &conditions, const LogicalPlan::Ptr &before,
            const LogicalPlan::Ptr &after) noexcept {
        try {
            record.join_order_changed = !same_join_order(before, after);
            if (!complete) return;
            auto access = CurrentAccess::get();
            for (const auto &condition : conditions.iterator()) {
                const auto eq = access.cast<const EqualTo>(condition);
                if (!eq) continue;
                const auto left = access.cast<const AttributeReference>(eq->left());
                const auto right = access.cast<const AttributeReference>(eq->right());
                if (!left || !right) continue;
                ++record.join_keys;
                if (counted_columns.count(left->expr_id()) && counted_columns.count(right->expr_id()))
                    ++record.join_keys_with_stats;
            }
            record.key_counts_available = true;
        } catch (...) {
            // Optional diagnostics cannot reject an otherwise legal plan.
        }
    }
};

std::optional<Expression::Ptr> conjunction(const ExpressionSet &conditions) {
    if (conditions.empty()) return {};
    auto result = conditions.iterator().front();
    for (size_t i = 1; i < conditions.size(); ++i) result = [&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, result, conditions.iterator()[i]); }();
    return result;
}
struct ItemIdsHash {
    size_t operator()(const JoinItemIds &ids) const {
        size_t hash = 0;
        for (auto id : ids) hash ^= std::hash<int32_t>{}(id) + (hash << 6) + (hash >> 2);
        return hash;
    }
};
bool better_cost(const Cost &candidate, const Cost &existing, const CostBasedJoinReorderOptions &options) {
    if (existing.card == 0 || existing.size == 0) return false;
    const auto rows = EstimationUtils::decimal_ratio_to_double(candidate.card, existing.card);
    const auto size = EstimationUtils::decimal_ratio_to_double(candidate.size, existing.size);
    return std::pow(rows, options.cardinality_weight) * std::pow(size, 1 - options.cardinality_weight) < 1;
}
struct PlanHash { size_t operator()(const LogicalPlan::Ptr &plan) const { return plan->hash_code(); } };
struct PlanEquals { bool operator()(const LogicalPlan::Ptr &a, const LogicalPlan::Ptr &b) const { return a->fast_equals(*b); } };
}

// C++ spelling of source mutable.LinkedHashMap[Set[Int], JoinPlan]: hash
// lookup plus stable insertion order; replacing a value never moves its slot.
class JoinReorderDP::JoinPlanMap {
public:
    JoinPlanMap() = default;
    JoinPlanMap(const JoinPlanMap &) = delete;
    JoinPlanMap &operator=(const JoinPlanMap &) = delete;
    JoinPlanMap(JoinPlanMap &&) = default;
    JoinPlanMap &operator=(JoinPlanMap &&) = default;
    const std::list<JoinPlan> &values() const { return ordered_; }
    size_t size() const { return ordered_.size(); }
    size_t candidates() const { return candidates_; }
    size_t built() const { return built_; }
    void consider(const JoinPlan &, const JoinPlan &, const CostBasedJoinReorderOptions &,
        const ExpressionSet &, const AttributeSet &, const std::optional<JoinGraphInfo> &,
        const LogicalPlan::Ptr &original, ExpressionSet &deferred);
    const JoinPlan *get(const JoinItemIds &ids) const {
        const auto found = index_.find(ids); return found == index_.end() ? nullptr : &*found->second;
    }
    void update(JoinPlan plan) {
        const auto found = index_.find(plan.item_ids);
        if (found != index_.end()) { *found->second = std::move(plan); return; }
        ordered_.push_back(std::move(plan));
        const auto position = std::prev(ordered_.end());
        index_.emplace(position->item_ids, position);
    }
private:
    size_t candidates_ = 0, built_ = 0;
    std::list<JoinPlan> ordered_;
    std::unordered_map<JoinItemIds, std::list<JoinPlan>::iterator, ItemIdsHash> index_;
};
void CostBasedJoinReorderOptions::validate() const {
    if (dp_threshold <= 0) throw std::invalid_argument("The maximum number must be a positive integer.");
    if (!(cardinality_weight >= 0 && cardinality_weight <= 1)) throw std::invalid_argument("The weight value must be in [0, 1].");
}
OrderedJoin::GCArgs OrderedJoin::prepare(PlanningOwnerAccess &access, Ptr left, Ptr right,
        JoinType::Ptr type, std::optional<Expression::Ptr> condition) {
    auto origin = capture_origin();
    auto children = BinaryLike<LogicalPlan>::prepare_children(access, {std::move(left), std::move(right)});
    if (!type || (condition && !*condition)) throw std::invalid_argument("null OrderedJoin parameter");
    StoredCondition stored;
    if (condition) stored = access.member(*condition);
    return {std::move(origin), std::move(children), {access.member(type), std::move(stored)}};
}
LogicalPlan::Attributes OrderedJoin::output() const {
    auto result = left()->output(); const auto right_output = right()->output();
    result.insert(result.end(), right_output.begin(), right_output.end()); return result;
}
LogicalPlan::Ptr OrderedJoin::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    return NodeFactory<OrderedJoin>::make(access, children.at(0), children.at(1), join_type(), condition());
}
LogicalPlan::Ptr OrderedJoin::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != size_t(bool(condition()))) throw std::invalid_argument("OrderedJoin expression arity");
    auto access = CurrentAccess::get();
    return NodeFactory<OrderedJoin>::make(access, left(), right(), join_type(),
        expressions.empty() ? std::optional<Expression::Ptr>{} : expressions.front());
}
bool OrderedJoin::same_parameters(const LogicalPlan &other) const {
    const auto &join = static_cast<const OrderedJoin &>(other);
    const auto own_condition = condition(), other_condition = join.condition();
    return *join_type() == *join.join_type() && bool(own_condition) == bool(other_condition) &&
        (!own_condition || (*own_condition)->fast_equals(**other_condition));
}
size_t OrderedJoin::parameter_hash() const {
    const auto value = condition();
    return join_type()->hash_code() ^ (value ? (*value)->hash_code() + 1 : 0);
}
std::string OrderedJoin::arg_string(int32_t fields) const {
    const auto value = condition();
    return join_type()->to_string() + (value ? ", " + (*value)->simple_string(fields) : "");
}
OrderedJoin::JsonFields OrderedJoin::json_fields() const {
    const auto value = condition();
    return {{"joinType", quote_json(join_type()->to_string())},
        {"condition", value ? (*value)->to_json() : "null"}};
}
Cost JoinReorderDP::JoinPlan::root_cost(const CostBasedJoinReorderOptions &options) const {
    if (item_ids.size() <= 1) return {0, 0};
    const auto stats = plan->stats(options.star_schema.statistics);
    return {stats.row_count.value(), stats.size_in_bytes};
}
bool JoinReorderDP::JoinPlan::better_than(const JoinPlan &other, const CostBasedJoinReorderOptions &options) const {
    return better_cost(plan_cost, other.plan_cost, options);
}
std::optional<JoinGraphInfo> JoinReorderDPFilters::build_join_graph_info(const CostBasedJoinReorderOptions &options,
    const std::vector<LogicalPlan::Ptr> &items, const ExpressionSet &conditions, const ItemIndex &item_index) {
    if (!options.dp_star_filter) return {};
    const auto star = [&] { auto access = CurrentAccess::get(); return NodeFactory<StarSchemaDetection>::make(access, options.star_schema); }()->find_star_joins(items, conditions.iterator());
    std::vector<LogicalPlan::Ptr> non_star;
    for (const auto &item : items) {
        if (std::none_of(star.begin(), star.end(), [&](const auto &member) { return member->fast_equals(*item); })) non_star.push_back(item);
    }
    if (star.empty() || non_star.empty()) return {};
    std::unordered_map<LogicalPlan::Ptr, int32_t, PlanHash, PlanEquals> item_map;
    for (const auto &item : item_index) item_map.insert_or_assign(item.first, item.second);
    JoinGraphInfo graph;
    for (const auto &plan : star) graph.star_joins.insert(item_map.at(plan));
    for (const auto &plan : non_star) graph.non_star_joins.insert(item_map.at(plan));
    return graph;
}
bool JoinReorderDPFilters::star_join_filter(const JoinItemIds &one, const JoinItemIds &other, const JoinGraphInfo &filters) {
    const auto join = united(one, other);
    return !overlaps(one, other) && (filters.star_joins.empty() || filters.non_star_joins.empty() ||
        subset(join, filters.star_joins) || subset(filters.star_joins, join) || subset(join, filters.non_star_joins));
}
void JoinReorderDP::JoinPlanMap::consider(const JoinPlan &one, const JoinPlan &other,
    const CostBasedJoinReorderOptions &options, const ExpressionSet &conditions, const AttributeSet &top_output,
    const std::optional<JoinGraphInfo> &filters, const LogicalPlan::Ptr &original, ExpressionSet &deferred) {
    if (overlaps(one.item_ids, other.item_ids)) return;
    if (filters && !JoinReorderDPFilters::star_join_filter(one.item_ids, other.item_ids, *filters)) return;
    const auto &one_plan = one.plan; const auto &other_plan = other.plan;
    const auto join_conditions = conditions.filter_not([&](const auto &e) { return can_evaluate(e, *one_plan); })
        .filter_not([&](const auto &e) { return can_evaluate(e, *other_plan); })
        .filter([&](const auto &e) { return e->references().subset_of(one_plan->output_set().united(other_plan->output_set())); });
    if (join_conditions.empty()) return;
    // A deferred predicate must still be evaluated when its inputs meet,
    // but cannot be the only reason to join two subplans.
    if (!deferred.empty()) {
        const auto edges = join_conditions.iterator();
        if (std::all_of(edges.begin(), edges.end(), [&](const auto &e) { return deferred.contains(e); })) return;
    }
    // Spark charges the two child roots, never the proposed parent. Compare
    // only after establishing a legal edge, before allocating Join/Project.
    ++candidates_;
    auto cost = one.plan_cost + one.root_cost(options);
    cost = cost + other.plan_cost;
    cost = cost + other.root_cost(options);
    auto ids = united(one.item_ids, other.item_ids);
    const auto *existing = get(ids);
    if (existing && !better_cost(cost, existing->plan_cost, options)) return;

    ++built_;
    const auto left = one.item_ids.size() >= other.item_ids.size() ? one_plan : other_plan;
    const auto right = one.item_ids.size() >= other.item_ids.size() ? other_plan : one_plan;
    const auto joined = [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, left, right, [&] { auto access = CurrentAccess::get(); return NodeFactory<Inner>::make(access); }(), conjunction(join_conditions), JoinHint::NONE); }();
    // All leaf pairs are considered before any compound candidates. Identify
    // risky edges here so another order can still win for the same region.
    if (original && ids.size() == 2 &&
        (attached_later(original, left, right, AttachmentCheck::CompoundSubtree) ||
         attached_later(original, right, left, AttachmentCheck::CompoundSubtree)) &&
        !JoinEstimation::has_key_evidence(*joined, options.star_schema.statistics)) {
        deferred = deferred.concat(join_conditions.iterator());
        return;
    }
    const auto collected = join_conditions.concat(one.join_conditions.iterator()).concat(other.join_conditions.iterator());
    const auto remaining = conditions.difference(collected.iterator());
    const auto needed_expressions = remaining.flat_map([](const auto &e) {
        const auto refs = e->references(); const auto attributes = refs.iterator();
        return Expression::Children(attributes.begin(), attributes.end());
    });
    const auto needed = AttributeSet::from_expressions(needed_expressions.iterator()).united(top_output);
    LogicalPlan::Attributes selected;
    for (const auto &attribute : joined->output()) if (needed.contains(*attribute)) selected.push_back(attribute);
    LogicalPlan::Ptr plan = joined;
    if (!joined->output_set().difference(attribute_set(selected)).empty())
        plan = [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Project::ProjectList(selected.begin(), selected.end()), joined); }();
    update({std::move(ids), plan, collected, std::move(cost)});
}
LogicalPlan::Ptr JoinReorderDP::search(const CostBasedJoinReorderOptions &options,
    const std::vector<LogicalPlan::Ptr> &items, const ExpressionSet &conditions, const LogicalPlan::Attributes &output) {
    return search_region(options, items, conditions, output, {});
}
LogicalPlan::Ptr JoinReorderDP::search_region(const CostBasedJoinReorderOptions &options,
    const std::vector<LogicalPlan::Ptr> &items, const ExpressionSet &conditions, const LogicalPlan::Attributes &output,
    const LogicalPlan::Ptr &original) {
    ExpressionSet deferred;
    options.validate();
    const auto start = std::chrono::steady_clock::now();
    JoinReorderDPFilters::ItemIndex item_index;
    std::vector<JoinPlanMap> found;
    found.emplace_back();
    for (size_t i = 0; i < items.size(); ++i) {
        const auto id = static_cast<int32_t>(i);
        item_index.emplace_back(items[i], id);
        found.front().update({{id}, items[i], {}, {0, 0}});
    }
    const auto filters = JoinReorderDPFilters::build_join_graph_info(options, items, conditions, item_index);
    const auto top_output = attribute_set(output);
    while (found.size() < items.size()) {
        JoinPlanMap next;
        const size_t level = found.size() - 1;
        for (size_t k = 0; k <= level / 2; ++k) {
            const auto &one_side = found[k].values();
            for (auto one = one_side.begin(); one != one_side.end(); ++one) {
                const auto &other_side = found[level - k].values();
                auto other = k == level - k ? one : other_side.begin();
                for (; other != other_side.end(); ++other) {
                    next.consider(*one, *other, options, conditions, top_output, filters, original, deferred);
                }
            }
        }
        found.push_back(std::move(next));
    }
    if (options.debug_log) {
        const auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
        size_t count = 0, candidates = 0, built = 0;
        for (const auto &level : found) {
            count += level.size();
            candidates += level.candidates();
            built += level.built();
        }
        options.debug_log("Join reordering finished. Duration: " + std::to_string(duration) + " ms, eligible pairs: " +
            std::to_string(candidates) + ", joins built: " + std::to_string(built) + ", number of items: " +
            std::to_string(items.size()) + ", number of plans in memo: " + std::to_string(count));
    }
    if (!deferred.empty() && found.back().size() == 0) return original;
    if (found.size() != items.size() || found.back().size() != 1) throw std::logic_error("JoinReorderDP final level must contain exactly one plan");
    const auto &winner = found.back().values().front();
    if (!(winner.join_conditions == conditions))
        throw std::logic_error("JoinReorderDP final plan has unconsumed conditions");
    const auto result = winner.plan;
    if (!deferred.empty() && same_join_order(original, result)) return original;
    const auto *project = dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = result; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    if (project && dynamic_cast<const Join *>([&] { const auto planning_checked_borrow = project->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && !same_sequence(project->project_list().to_vector(), output)) {
        if (!(top_output == project->output_set())) throw std::logic_error("JoinReorderDP final Project output set differs");
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Project::ProjectList(output.begin(), output.end()), project->child(), project->projection_options()); }();
    }
    if (!same_output(result, output)) return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Project::ProjectList(output.begin(), output.end()), result); }();
    return result;
}
std::pair<CostBasedJoinReorder::Items, ExpressionSet> CostBasedJoinReorder::extract_inner_joins(const Ptr &plan) {
    if (const auto *join = joinable(plan)) {
        auto left = extract_inner_joins(join->left());
        auto right = extract_inner_joins(join->right());
        left.first.insert(left.first.end(), right.first.begin(), right.first.end());
        left.second = left.second.concat(right.second.iterator()).concat(split_conjunctive_predicates(*join->condition()));
        return left;
    }
    if (const auto *project = dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
        if (joinable(project->child()) && attributes_only(*project)) return extract_inner_joins(project->child());
    return {{plan}, {}};
}
LogicalPlan::Ptr CostBasedJoinReorder::replace_with_ordered_join(const Ptr &plan) {
    if (const auto *join = joinable(plan)) {
        const auto left = replace_with_ordered_join(join->left());
        const auto right = replace_with_ordered_join(join->right());
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<OrderedJoin>::make(access, left, right, join->join_type(), join->condition()); }();
    }
    // Source marker recursion through Project deliberately has no Attribute-only guard.
    if (const auto *project = dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        if (joinable(project->child())) return project->with_new_children({replace_with_ordered_join(project->child())});
    }
    return plan;
}
LogicalPlan::Ptr CostBasedJoinReorder::reorder(const Ptr &plan, const LogicalPlan::Attributes &output) const {
    auto extracted = extract_inner_joins(plan);
    const auto options = options_value();
    RegionTrace trace;
    auto &record = trace.record;
    record.input_relations = extracted.first.size();
    const auto skip = [&](const char *reason) {
        auto result = replace_with_ordered_join(plan);
        record.outcome = reason;
        return result;
    };
    if (extracted.first.size() <= 2) return skip("too_few_inputs");
    if (extracted.first.size() > static_cast<size_t>(options.dp_threshold)) return skip("above_threshold");
    if (extracted.second.empty()) return skip("no_conditions");
    for (const auto &item : extracted.first) {
        const auto stats = item->stats(options.star_schema.statistics);
        ++record.checked_row_counts;
        if (!stats.row_count) return skip("missing_row_count");
        ++record.known_row_counts;
        if (trace.observer) trace.observe_columns(stats);
    }
    // DP only consumes predicates that span both children. A local
    // ON conjunct (including a constant) has no such edge. Preserve its
    // original evaluation site, even if the output includes all its columns.
    for (const auto &condition : extracted.second.iterator()) {
        const auto references = condition->references();
        for (const auto &item : extracted.first)
            if (references.subset_of(item->output_set())) return skip("single_input_condition");
    }
    using Clock = std::chrono::steady_clock;
    const auto start = trace.observer ? Clock::now() : Clock::time_point{};
    const bool extra_key = extracted.first.size() >= 4 && can_add_key(plan, plan, extracted.first, extracted.second);
    const auto selected = JoinReorderDP::search_region(options, extracted.first, extracted.second, output,
        extra_key ? plan : Ptr{});
    if (trace.observer)
        record.search_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count();
    const auto check = extra_key ? AttachmentCheck::CommonSubtree : AttachmentCheck::Original;
    if (selected == plan || unestimated_branch(plan, selected, options.star_schema.statistics, check)) {
        if (trace.observer) trace.observe_result(extracted.second, plan, plan);
        return skip("unestimated_branch");
    }
    if (options.cardinality_weight < 1 && wide_unestimated_branch(plan, selected, options.star_schema)) {
        if (trace.observer) trace.observe_result(extracted.second, plan, plan);
        return skip("wide_unestimated_branch");
    }
    if (trace.observer) trace.observe_result(extracted.second, plan, selected);
    auto result = replace_with_ordered_join(selected);
    record.outcome = "performed";
    return result;
}
LogicalPlan::Ptr CostBasedJoinReorder::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null CostBasedJoinReorder plan");
    if (!options_value().star_schema.statistics.cbo_enabled || !options_value().join_reorder_enabled) return plan;
    const auto result = plan->transform_down_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::INNER_LIKE_JOIN);
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        if (joinable(node)) return reorder(node, node->output());
        if (const auto *project = dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
            if (joinable(project->child()) && attributes_only(*project)) return reorder(node, node->output());
        return {};
    });
    return result->transform([](const Ptr &node) -> std::optional<Ptr> {
        if (const auto *join = dynamic_cast<const OrderedJoin *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, join->left(), join->right(), join->join_type(), join->condition(), JoinHint::NONE); }();
        return {};
    });
}
} // namespace lemo::catalyst
