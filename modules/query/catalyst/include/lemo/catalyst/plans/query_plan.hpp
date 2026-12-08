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
#pragma once
#include "lemo/catalyst/expressions/attribute_map.hpp"
#include "lemo/catalyst/plans/plan_schema.hpp"
#include "lemo/catalyst/expressions/attribute_set.hpp"
#include "lemo/catalyst/expressions/plan_expression.hpp"
#include "lemo/catalyst/trees/planning_fields.hpp"
#include "lemo/catalyst/expressions/planning_native_values.hpp"
#include <unordered_map>

namespace lemo::catalyst {
class SortOrder;
template<> struct NativeQualification<PlanSchema> {
    static PlanSchema prepare(PlanSchema schema) {
        for (auto &field : schema.fields) field = NativeQualification<StructField>::prepare(std::move(field));
        return schema;
    }
    static void validate(const PlanSchema &schema) {
        for (const auto &field : schema.fields) NativeQualification<StructField>::validate(field);
    }
};
namespace detail {
// C++ self-type mixin marker for the ReferenceAllColumns trait.
class ReferenceAllColumnsMarker { public: virtual ~ReferenceAllColumnsMarker() = default; };
}
struct PlanOperatorIdHash {
    size_t operator()(const cppgc::Member<const AnyTreeNode> &key) const {
        auto access = CurrentAccess::get(); return access.identity_hash(access.local(key));
    }
};
struct PlanOperatorIdEquals {
    bool operator()(const cppgc::Member<const AnyTreeNode> &left, const cppgc::Member<const AnyTreeNode> &right) const {
        auto access = CurrentAccess::get(); return access.same_identity(access.local(left), access.local(right));
    }
};
template<> struct PlanningNativePolicy<PlanOperatorIdHash> : std::true_type {};
template<> struct PlanningNativePolicy<PlanOperatorIdEquals> : std::true_type {};
class PlanOperatorIds final : public execution::PlanningHeapObject {
    using Ids = std::unordered_map<cppgc::Member<const AnyTreeNode>, int64_t, PlanOperatorIdHash, PlanOperatorIdEquals>;
    struct GCArgs { std::tuple<Ids> fields; };
    friend struct NodeFactory<PlanOperatorIds>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {{Ids{}}}; }
public:
    PlanOperatorIds(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    static PlanningBorrow<const PlanOperatorIds> get();
    void set(AnyTreeNode::AnyPtr node, int64_t id) const {
        auto access = CurrentAccess::get(); fields_.get<0>().insert_or_assign(access.member(node), id);
    }
    std::optional<int64_t> lookup(AnyTreeNode::AnyPtr node) const {
        auto access = CurrentAccess::get(); const auto &ids = fields_.get<0>();
        const auto found = ids.find(access.member(node));
        return found == ids.end() ? std::nullopt : std::optional<int64_t>(found->second);
    }
    void clear() const { fields_.get<0>().clear(); }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
private:
    mutable PlanningFields<Ids> fields_;
};
// Existential QueryPlan[_] role. The same LP/PP object supplies the view;
// it is not another tree, owner, evaluator or serialization representation.
class QueryPlanNode {
public:
    virtual ~QueryPlanNode() = default;
    virtual AnyTreeNode::AnyPtr as_tree_node() const = 0;
};
template<class PlanType> class QueryPlan : public TreeNode<PlanType>, public QueryPlanNode {
public:
    AnyTreeNode::AnyPtr as_tree_node() const final { return this->self(); }
    using Ptr = typename TreeNode<PlanType>::Ptr;
    using Children = typename TreeNode<PlanType>::Children;
    using ExprPtr = Expression::Ptr;
    using Expressions = std::vector<ExprPtr>;
    using Attributes = std::vector<AttributePtr>;
    using AttrMapping = std::vector<std::pair<AttributePtr, AttributePtr>>;
    using Rule = typename TreeNode<PlanType>::Rule;
    using Condition = typename TreeNode<PlanType>::Condition;
    using OutputRule = std::function<std::optional<std::pair<Ptr, AttrMapping>>(const Ptr &)>;
    virtual Attributes output() const = 0;
    virtual std::vector<execution::PlanningBorrow<const SortOrder>> output_ordering() const { return {}; }
    AttributeSet output_set() const { return cached_value<0>(&QueryPlan::compute_output_set); }
    virtual AttributeSet input_set() const {
        if (this->children().size() == 1) return this->children()[0]->output_set();
        std::vector<AttributeSet> sets;
        for (const auto &child : this->children()) sets.push_back(child->output_set());
        return AttributeSet::from_attribute_sets(sets);
    }
    virtual AttributeSet produced_attributes() const { return {}; }
    virtual AttributeSet references() const { return cached_value<1>(&QueryPlan::compute_references); }
    virtual bool deterministic() const { return cached_value<2>(&QueryPlan::compute_deterministic); }
    AttributeSet missing_input() const { return references().difference(input_set()); }
    auto expressions() const {
        ensure_expressions();
        return this->member_view(*cache_fields_.template get<3>());
    }
    Ptr map_expressions(const std::function<ExprPtr(const ExprPtr &)> &function) const {
        Expressions replacement;
        bool changed = false;
        for (const auto &expression : expressions()) {
            auto after = CurrentOrigin::with_origin(expression->origin(), [&] { return function(expression); });
            if (!after) throw std::invalid_argument("null QueryPlan expression replacement");
            if (after->fast_equals(*expression)) replacement.push_back(expression);
            else { changed = true; replacement.push_back(std::move(after)); }
        }
        if (!changed) return this->self();
        // QueryPlan.mapExpressions invokes the public makeCopy in Spark.
        return this->with_make_copy_context([&] {
            return CurrentOrigin::with_origin(this->origin(), [&] {
                auto copy = copy_with_expressions(std::move(replacement));
                require_plan(copy);
                copy->copy_tags_from(*this);
                return copy;
            });
        });
    }
    Ptr transform_expressions(const Expression::Rule &rule) const { return transform_expressions_down(rule); }
    Ptr transform_expressions_down(const Expression::Rule &rule) const {
        return transform_expressions_down_with_pruning(this->always_process, unknown_rule_id, rule);
    }
    Ptr transform_expressions_up(const Expression::Rule &rule) const {
        return transform_expressions_up_with_pruning(this->always_process, unknown_rule_id, rule);
    }
    Ptr transform_expressions_with_pruning(const Condition &condition, RuleId id, const Expression::Rule &rule) const {
        return transform_expressions_down_with_pruning(condition, id, rule);
    }
    Ptr transform_expressions_down_with_pruning(const Condition &condition, RuleId id, const Expression::Rule &rule) const {
        return map_expressions([&](const ExprPtr &e) { return e->transform_down_with_pruning(condition, id, rule); });
    }
    Ptr transform_expressions_up_with_pruning(const Condition &condition, RuleId id, const Expression::Rule &rule) const {
        return map_expressions([&](const ExprPtr &e) { return e->transform_up_with_pruning(condition, id, rule); });
    }
    Ptr transform_all_expressions(const Expression::Rule &rule) const {
        return transform_all_expressions_with_pruning(this->always_process, unknown_rule_id, rule);
    }
    virtual Ptr transform_all_expressions_with_pruning(const Condition &condition, RuleId id, const Expression::Rule &rule) const {
        return this->transform_with_pruning(condition, id, [&](const Ptr &p) -> std::optional<Ptr> {
            return p->transform_expressions_with_pruning(condition, id, rule);
        });
    }
    Ptr transform_all_expressions_with_subqueries(const Expression::Rule &rule) const {
        return transform_with_subqueries([&](const Ptr &p) -> std::optional<Ptr> { return p->transform_expressions(rule); });
    }
    auto subqueries() const {
        ensure_subqueries();
        return this->member_view(*cache_fields_.template get<4>());
    }
    Children subqueries_all() const {
        Children top;
        this->foreach([&](const Ptr &p) { top.insert(top.end(), p->subqueries().begin(), p->subqueries().end()); });
        auto result = top;
        for (const auto &subquery : top) {
            auto nested = subquery->subqueries_all();
            result.insert(result.end(), nested.begin(), nested.end());
        }
        return result;
    }
    Ptr transform_with_subqueries(const Rule &rule) const { return transform_down_with_subqueries(rule); }
    Ptr transform_down_with_subqueries(const Rule &rule) const {
        return transform_down_with_subqueries_and_pruning(this->always_process, unknown_rule_id, rule);
    }
    Ptr transform_up_with_subqueries(const Rule &rule) const {
        return this->transform_up([&](const Ptr &p) -> std::optional<Ptr> {
            auto transformed = p->transform_expressions_up([&](const ExprPtr &e) -> std::optional<ExprPtr> {
                if (const auto *pe = dynamic_cast<const PlanExpressionNode *>(&*e))
                    return pe->with_new_plan_node(expression_plan(*pe)->transform_up_with_subqueries(rule));
                return {};
            });
            return apply_rule(rule, transformed);
        });
    }
    Ptr transform_down_with_subqueries_and_pruning(const Condition &condition, RuleId id, const Rule &rule) const {
        return this->transform_down_with_pruning(condition, id, [&](const Ptr &p) -> std::optional<Ptr> {
            auto transformed = apply_rule(rule, p);
            return transformed->transform_expressions_down([&](const ExprPtr &e) -> std::optional<ExprPtr> {
                if (const auto *pe = dynamic_cast<const PlanExpressionNode *>(&*e))
                    return pe->with_new_plan_node(expression_plan(*pe)->transform_down_with_subqueries_and_pruning(condition, id, rule));
                return {};
            });
        });
    }
    Ptr transform_up_with_subqueries_and_pruning(const Condition &condition, RuleId id, const Rule &rule) const {
        return this->transform_up_with_pruning(condition, id, [&](const Ptr &p) -> std::optional<Ptr> {
            auto transformed = p->transform_expressions_up_with_pruning([&](const TreePatternBits &bits) {
                return bits.contains_pattern(TreePattern::PLAN_EXPRESSION) && condition(bits);
            }, unknown_rule_id, [&](const ExprPtr &e) -> std::optional<ExprPtr> {
                if (const auto *pe = dynamic_cast<const PlanExpressionNode *>(&*e))
                    return pe->with_new_plan_node(expression_plan(*pe)->transform_up_with_subqueries_and_pruning(condition, id, rule));
                return {};
            });
            return apply_rule(rule, transformed);
        });
    }
    void foreach_with_subqueries(const std::function<void(const Ptr &)> &function) const {
        this->foreach([&](const Ptr &p) {
            function(p);
            for (const auto &subquery : p->subqueries()) subquery->foreach_with_subqueries(function);
        });
    }
    template<class T, class F> std::vector<T> collect_with_subqueries(F function) const {
        auto result = this->template collect<T>(function);
        for (const auto &subquery : subqueries_all()) {
            auto values = subquery->template collect<T>(function);
            result.insert(result.end(), values.begin(), values.end());
        }
        return result;
    }
    std::vector<typename TreeNode<PlanType>::AnyPtr> inner_children() const override {
        auto queries = subqueries();
        return {queries.begin(), queries.end()};
    }
    virtual Attributes all_attributes() const {
        Attributes result;
        for (const auto &child : this->children()) { auto attrs = child->output(); result.insert(result.end(), attrs.begin(), attrs.end()); }
        return result;
    }
    const PlanSchema &schema() const {
        auto &slot = cache_fields_.template get<5>();
        if (!slot) { auto next = qualify_native(compute_schema()); if (!slot) slot.emplace(std::move(next)); }
        return slot->get();
    }
    std::string schema_string() const {
        std::string text = "root\n";
        for (const auto &field : schema().fields)
            text += " |-- " + field.name + ": " + field.data_type.ToString() + " (nullable = " + (field.nullable ? "true" : "false") + ")\n";
        return text;
    }
    std::string simple_string(int32_t max_fields = 25) const override {
        return state_prefix() + AnyTreeNode::simple_string(max_fields);
    }
    std::string verbose_string(int32_t max_fields) const override { return simple_string(max_fields); }
    std::string simple_string_with_node_id() const override { return this->node_name() + " (" + operator_id() + ')'; }
    virtual std::string verbose_string_with_operator_id(int32_t max_fields = 25) const {
        const auto arguments = this->arg_string(max_fields);
        return "\n" + formatted_node_name() + (arguments.empty() ? "\n" : "\nArguments: " + arguments + "\n");
    }
    bool is_canonicalized_plan() const { return cache_fields_.template get<7>(); }
    Ptr canonicalized() const {
        auto access = CurrentAccess::get();
        auto &slot = cache_fields_.template get<6>();
        if (!slot) { auto next = compute_canonicalized(); if (!slot) slot = access.member(next); }
        return access.local(slot);
    }
    void Trace(cppgc::Visitor *visitor) const {
        TreeNode<PlanType>::Trace(visitor);
        cache_fields_.Trace(visitor);
    }
    bool same_result(const PlanType &other) const { return canonicalized()->fast_equals(*other.canonicalized()); }
    size_t semantic_hash() const { return canonicalized()->hash_code(); }
    static ExprPtr normalize_expressions(const ExprPtr &expression, const Attributes &input) {
        auto access = CurrentAccess::get();
        std::unordered_map<ExprId, int64_t, ExprIdHash> ordinals;
        for (size_t i = 0; i < input.size(); ++i) ordinals.emplace(input[i]->expr_id(), static_cast<int64_t>(i));
        auto transformed = expression->transform_up([&](const ExprPtr &e) -> std::optional<ExprPtr> {
            if (const auto *pe = dynamic_cast<const PlanExpressionNode *>(&*e)) {
                auto plan = expression_plan(*pe)->transform_all_expressions_with_pruning([](const TreePatternBits &bits) {
                    return bits.contains_pattern(TreePattern::OUTER_REFERENCE);
                }, unknown_rule_id, [&](const ExprPtr &outer) -> std::optional<ExprPtr> {
                    if (const auto *ref = dynamic_cast<const OuterReference *>(&*outer)) {
                        auto normalized = normalize_expressions(ref->expression(), input);
                        auto named = access.template cast<const NamedExpression>(normalized);
                        if (!named) throw std::logic_error("outer normalization lost NamedExpression");
                        return NodeFactory<OuterReference>::make(access, std::move(named));
                    }
                    return {};
                });
                return pe->with_new_plan_node(std::move(plan));
            }
            if (const auto *attribute = dynamic_cast<const AttributeReference *>(&*e)) {
                const auto found = ordinals.find(attribute->expr_id());
                if (found != ordinals.end()) return attribute->with_expr_id(ExprId(found->second));
            }
            if (const auto *alias = dynamic_cast<const Alias *>(&*e))
                return NodeFactory<Alias>::make(access, alias->child(), alias->name(), ExprId(0), alias->qualifier(),
                    alias->explicit_metadata(), alias->non_inheritable_metadata_keys());
            return {};
        });
        return transformed->canonicalized();
    }
    Ptr rewrite_attrs(const AttributeMap<AttributePtr> &mapping) const {
        return transform_expressions([&](const ExprPtr &e) -> std::optional<ExprPtr> {
            if (const auto *attribute = dynamic_cast<const AttributeReference *>(&*e)) return update_attr(*attribute, mapping);
            if (const auto *pe = dynamic_cast<const PlanExpressionNode *>(&*e))
                return pe->with_new_plan_node(update_outer_references_in_subquery(expression_plan(*pe), mapping));
            return {};
        });
    }
    virtual Ptr transform_up_with_new_output(const OutputRule &rule,
        const std::function<bool(const Ptr &)> &skip = [](const Ptr &) { return false; },
        const std::function<bool(const Ptr &)> &can_get_output = [](const Ptr &) { return true; }) const {
        const auto rewrite = [&](const auto &self, const Ptr &plan) -> std::pair<Ptr, AttrMapping> {
            if (skip(plan)) return {plan, {}};
            AttrMapping mapping;
            auto rewritten = plan->map_children([&](const Ptr &child) {
                auto result = self(self, child);
                mapping.insert(mapping.end(), result.second.begin(), result.second.end());
                return result.first;
            });
            if (!mapping.empty() && !dynamic_cast<const detail::ReferenceAllColumnsMarker *>(&*plan)) {
                AttrMapping relevant;
                const auto refs = plan->references();
                for (const auto &entry : mapping) if (refs.contains(*entry.first)) relevant.push_back(entry);
                if (!relevant.empty()) {
                    std::unordered_map<ExprId, ExprId, ExprIdHash> unique;
                    for (const auto &entry : relevant) {
                        auto inserted = unique.emplace(entry.first->expr_id(), entry.second->expr_id());
                        if (!inserted.second && inserted.first->second != entry.second->expr_id())
                            throw std::logic_error("Found duplicate rewrite attributes");
                    }
                    rewritten = rewritten->rewrite_attrs(AttributeMap<AttributePtr>(std::move(relevant)));
                }
            }
            auto after = CurrentOrigin::with_origin(this->origin(), [&] {
                return rule(rewritten).value_or(std::make_pair(rewritten, AttrMapping{}));
            });
            require_plan(after.first);
            AttrMapping valid;
            for (const auto &entry : after.second) if (entry.first->expr_id() != entry.second->expr_id()) valid.push_back(entry);
            const AttributeMap<AttributePtr> updated(valid);
            AttrMapping propagated;
            for (const auto &entry : mapping)
                propagated.emplace_back(entry.first, updated.get_or_else(*entry.second, [&] { return entry.second; }));
            const auto transferred = propagated;
            for (const auto &entry : valid) {
                const bool present = std::any_of(transferred.begin(), transferred.end(), [&](const auto &existing) { return existing.second->fast_equals(*entry.second); });
                if (!present) propagated.push_back(entry);
            }
            if (can_get_output(plan) && !propagated.empty()) {
                const auto output = after.first->output_set();
                propagated.erase(std::remove_if(propagated.begin(), propagated.end(), [&](const auto &entry) { return !output.contains(*entry.second); }), propagated.end());
            }
            if (after.first != plan) after.first->copy_tags_from(*plan);
            return {after.first, std::move(propagated)};
        };
        return rewrite(rewrite, this->self()).first;
    }
protected:
    static Ptr expression_plan(const PlanExpressionNode &expression) {
        auto access = CurrentAccess::get();
        auto plan = access.template cast<const PlanType>(expression.plan_node());
        if (!plan) throw std::invalid_argument("QueryPlan subquery belongs to an incompatible plan family");
        return plan;
    }
    virtual std::string state_prefix() const { return !this->children().empty() && !missing_input().empty() ? "!" : ""; }
    virtual std::string formatted_node_name() const {
        auto name = "(" + operator_id() + ") " + this->node_name();
        if (auto id = this->get_tag_value(TreeNodeTag<int>{"wholeStageCodegenId"})) name += " [codegen id : " + std::to_string(*id) + ']';
        return name;
    }
    using PreparedOrigin = typename TreeNode<PlanType>::PreparedOrigin;
    QueryPlan(execution::PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept
        : TreeNode<PlanType>(access, std::move(origin)), cache_fields_(std::tuple<
            std::optional<AttributeSetStored>, std::optional<AttributeSetStored>, std::optional<bool>,
            std::optional<std::vector<cppgc::Member<const Expression>>>,
            std::optional<std::vector<cppgc::Member<const PlanType>>>,
            std::optional<QualifiedNative<PlanSchema>>, cppgc::Member<const PlanType>, bool>{}) {}
    // Explicit Product replacement: only ordinary constructor expressions,
    // in constructor/sequence order. Nodes retain their typed nested fields;
    // copy reconstructs the same shape and preserves all non-expression args.
    virtual Expressions expression_arguments() const = 0;
    virtual Ptr copy_with_expressions(Expressions) const = 0;
    TreePatternBits compute_pattern_bits() const override {
        auto bits = TreeNode<PlanType>::compute_pattern_bits();
        for (const auto &e : expressions()) bits.merge(e->tree_pattern_bits());
        return bits;
    }
    virtual Ptr do_canonicalize() const {
        auto access = CurrentAccess::get();
        Children children;
        for (const auto &child : this->children()) children.push_back(child->canonicalized());
        int64_t id = -1;
        const auto input = all_attributes();
        auto normalized = map_expressions([&](const ExprPtr &e) -> ExprPtr {
            if (const auto *alias = dynamic_cast<const Alias *>(&*e))
                return NodeFactory<Alias>::make(access, normalize_expressions(alias->child(), input), "", ExprId(++id), alias->qualifier());
            if (const auto *attribute = dynamic_cast<const AttributeReference *>(&*e)) {
                const bool found = std::any_of(input.begin(), input.end(), [&](const auto &a) { return a->expr_id() == attribute->expr_id(); });
                if (!found) return attribute->with_expr_id(ExprId(++id))->canonicalized();
            }
            return normalize_expressions(e, input);
        });
        return normalized->with_new_children(std::move(children));
    }
private:
    std::string operator_id() const {
        const auto id = PlanOperatorIds::get()->lookup(this->any_self());
        return id ? std::to_string(*id) : "unknown";
    }
    static void require_plan(const Ptr &plan) { if (!plan) throw std::invalid_argument("null QueryPlan replacement"); }
    static Ptr apply_rule(const Rule &rule, const Ptr &input) {
        auto result = rule(input).value_or(input); require_plan(result); return result;
    }
    static AttributeSet attribute_set(const Attributes &attributes) {
        return AttributeSet::from_expressions(Expressions(attributes.begin(), attributes.end()));
    }
    static AttributePtr update_attr(const AttributeReference &attribute, const AttributeMap<AttributePtr> &mapping) {
        auto access = CurrentAccess::get();
        auto target = mapping.get(attribute);
        if (!target) return attribute.to_attribute();
        return NodeFactory<AttributeReference>::make(access, attribute.name(), (*target)->data_type(), attribute.nullable(),
            attribute.metadata(), (*target)->expr_id(), attribute.qualifier(), (*target)->type_annotations());
    }
protected:
    virtual Ptr update_outer_references_in_subquery(const Ptr &plan, const AttributeMap<AttributePtr> &mapping) const {
        auto access = CurrentAccess::get();
        return plan->transform_down([&](const Ptr &p) -> std::optional<Ptr> {
            return p->transform_expressions([&](const ExprPtr &e) -> std::optional<ExprPtr> {
                if (const auto *outer = dynamic_cast<const OuterReference *>(&*e)) {
                    if (const auto *attribute = dynamic_cast<const AttributeReference *>(&*outer->expression()))
                        return NodeFactory<OuterReference>::make(access, update_attr(*attribute, mapping));
                }
                if (const auto *pe = dynamic_cast<const PlanExpressionNode *>(&*e))
                    return pe->with_new_plan_node(update_outer_references_in_subquery(expression_plan(*pe), mapping));
                return {};
            });
        });
    }
private:
    // Owner-confined cache publication preserves first successful publication:
    // compute and all allocations finish before changing the persistent slot.
    // A throwing computation leaves it empty, and reentrant computation cannot
    // replace a result that an inner invocation already published.
    template<std::size_t I, class F> auto cached_value(F compute) const {
        auto &slot = cache_fields_.template get<I>();
        auto access = CurrentAccess::get();
        if constexpr (I == 2) {
            if (!slot) { auto next = (this->*compute)(); if (!slot) slot.emplace(next); }
            return *slot;
        } else {
            if (slot) return FieldRead<AttributeSetStored>::read_cached(access, *slot);
            auto next = (this->*compute)();
            auto stored = FieldCodec<AttributeSet>::store(access, std::move(next));
            if (!slot) slot.emplace(std::move(stored));
            return FieldRead<AttributeSetStored>::read(access, *slot);
        }
    }
    void ensure_expressions() const {
        auto &slot = cache_fields_.template get<3>();
        if (slot) return;
        auto values = expression_arguments();
        auto access = CurrentAccess::get();
        std::vector<cppgc::Member<const Expression>> stored;
        stored.reserve(values.size());
        for (const auto &value : values) stored.push_back(access.member(value));
        if (!slot) slot.emplace(std::move(stored));
    }
    void ensure_subqueries() const {
        auto &slot = cache_fields_.template get<4>();
        if (slot) return;
        Children queries;
        for (const auto &e : expressions()) if (e->tree_pattern_bits().contains_pattern(TreePattern::PLAN_EXPRESSION)) {
            auto plans = e->template collect<Ptr>([](const ExprPtr &node) -> std::optional<Ptr> {
                if (const auto *pe = dynamic_cast<const PlanExpressionNode *>(&*node)) return expression_plan(*pe);
                return {};
            });
            queries.insert(queries.end(), plans.begin(), plans.end());
        }
        auto access = CurrentAccess::get();
        std::vector<cppgc::Member<const PlanType>> stored;
        stored.reserve(queries.size());
        for (const auto &query : queries) stored.push_back(access.member(query));
        if (!slot) slot.emplace(std::move(stored));
    }
    AttributeSet compute_output_set() const { return attribute_set(output()); }
    AttributeSet compute_references() const {
        auto values = expressions();
        return AttributeSet::from_expressions(Expressions(values.begin(), values.end())).difference(produced_attributes());
    }
    bool compute_deterministic() const {
        return std::all_of(expressions().begin(), expressions().end(), [](const auto &e) { return e->deterministic(); }) &&
            std::all_of(this->children().begin(), this->children().end(), [](const auto &c) { return c->deterministic(); });
    }
    virtual PlanSchema compute_schema() const {
        PlanSchema schema;
        for (const auto &a : output()) schema.fields.push_back({a->name(), a->data_type(), a->nullable(), a->metadata(), a->type_annotations()});
        return schema;
    }
    Ptr compute_canonicalized() const {
        auto plan = do_canonicalize(); require_plan(plan);
        if (&*plan == this) { auto children = this->children(); plan = this->make_copy(Children(children.begin(), children.end())); }
        static_cast<const QueryPlan &>(*plan).cache_fields_.template get<7>() = true;
        return plan;
    }
    mutable PlanningFields<std::optional<AttributeSetStored>, std::optional<AttributeSetStored>, std::optional<bool>,
        std::optional<std::vector<cppgc::Member<const Expression>>>,
        std::optional<std::vector<cppgc::Member<const PlanType>>>,
        std::optional<QualifiedNative<PlanSchema>>, cppgc::Member<const PlanType>, bool> cache_fields_;

};
template<class BasePlan> class ReferenceAllColumns : public BasePlan, public detail::ReferenceAllColumnsMarker {
public:
    AttributeSet references() const final {
        auto &slot = references_.template get<0>();
        auto access = CurrentAccess::get();
        if (!slot) {
            std::vector<AttributeSet> sets;
            for (const auto &child : this->children()) sets.push_back(child->output_set());
            auto stored = FieldCodec<AttributeSet>::store(access, AttributeSet::from_attribute_sets(sets));
            if (!slot) slot.emplace(std::move(stored));
        }
        return FieldRead<AttributeSetStored>::read(access, *slot);
    }
    void Trace(cppgc::Visitor *visitor) const override { BasePlan::Trace(visitor); references_.Trace(visitor); }
protected:
    using BasePlan::BasePlan;
private:
    // ReferenceAllColumns.scala's transient final lazy val. Do not delegate to
    // the overridable input_set() or retain an owner-local AttributeSet facade.
    mutable PlanningFields<std::optional<AttributeSetStored>> references_{std::tuple<std::optional<AttributeSetStored>>{}};
};
} // namespace lemo::catalyst
