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
#include "lemo/catalyst/trees/origin.hpp"
#include "lemo/catalyst/trees/tree_patterns.hpp"
#include "lemo/catalyst/trees/lazy_sequence.hpp"
#include "lemo/catalyst/rules/rule_id.hpp"
#include <algorithm>
#include "lemo/catalyst/trees/planning_children_view.hpp"
#include "lemo/catalyst/trees/planning_tags.hpp"
#include <bitset>
#include <cstdint>
#include <cstddef>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <limits>
#include <iosfwd>
#include <string>
#include <stdexcept>
#include <typeindex>
#include <type_traits>
#include <utility>
#include <vector>

namespace lemo::catalyst {
using execution::PlanningOwnerAccess;
using execution::CurrentAccess;

// Synchronous java.util.ArrayList[Boolean] rendering argument. This is not a
// planning field: it owns only nullable Boolean cells and retains list identity.
class TreeStringLastChildren final {
public:
    using Ptr = std::shared_ptr<TreeStringLastChildren>;
    int32_t size() const noexcept { return static_cast<int32_t>(values_.size()); }
    std::optional<bool> get(int32_t index) const { return values_.at(checked_index(index)); }
    void set(int32_t index, std::optional<bool> value) { values_.at(checked_index(index)) = value; }
    void add(std::optional<bool> value) {
        if (values_.size() == static_cast<size_t>(INT32_MAX)) throw std::length_error("tree rendering list capacity");
        values_.push_back(value);
        ++modifications_;
    }
    void remove(int32_t index) {
        const auto offset = checked_index(index);
        values_.erase(values_.begin() + offset);
        ++modifications_;
    }
    uint32_t modifications() const noexcept { return modifications_; }
private:
    size_t checked_index(int32_t index) const {
        if (index < 0 || index >= size()) throw std::out_of_range("tree rendering list index");
        return static_cast<size_t>(index);
    }
    std::vector<std::optional<bool>> values_;
    uint32_t modifications_ = 0;
};

// A copied handle retains the same callable target when the caller rebinds its
// variable during append. No planning graph, callback registry or GC field is
// introduced; lvalue functors are borrowed only for the synchronous call.
class TreeStringAppendFunction final {
    using Function = std::function<void(const std::string &)>;
public:
    TreeStringAppendFunction() = default;
    TreeStringAppendFunction(std::nullptr_t) noexcept {}
    template<class F, std::enable_if_t<
        std::is_invocable_r_v<void, F &, const std::string &> &&
        !std::is_same_v<std::decay_t<F>, TreeStringAppendFunction>, int> = 0>
    TreeStringAppendFunction(F &&function) {
        if constexpr (std::is_lvalue_reference_v<F> && std::is_class_v<std::decay_t<F>> &&
                      !std::is_same_v<std::decay_t<F>, Function>)
            function_ = std::make_shared<const Function>(std::ref(function));
        else function_ = std::make_shared<const Function>(std::forward<F>(function));
    }
    void operator()(const std::string &part) const {
        if (!function_) throw std::bad_function_call();
        (*function_)(part);
    }
private:
    std::shared_ptr<const Function> function_;
};

// A source Int remains signed until the actual sequence-take operation. Never
// use this for forwarding a child's maxFields argument or the truncation test.
inline size_t diagnostic_field_count(int32_t max_fields) noexcept {
    return max_fields > 0 ? static_cast<size_t>(max_fields) : 0;
}
inline bool diagnostic_fields_truncated(size_t size, int32_t max_fields) noexcept {
    return max_fields < 0 || size > static_cast<size_t>(max_fields);
}

// Type-erased diagnostics allow a LogicalPlan's inner child to be a physical
// plan. Ordinary traversal and rewriting remain in TreeNode<BaseType>.
class AnyTreeNode : public execution::PlanningHeapObject {
public:
    using AnyPtr = execution::PlanningBorrow<const AnyTreeNode>;
    using JsonFields = std::vector<std::pair<std::string, std::string>>;
protected:
    // Owned native Origin snapshot. Preparation can allocate while copying
    // UTF-16 fields; consuming a successfully prepared value only moves it.
    // Internal constructors consume each instance once; ordinary callers do
    // not receive a reusable prepared-token construction API.
    class PreparedOrigin final {
    public:
        PreparedOrigin(PreparedOrigin &&) noexcept = default;
        PreparedOrigin(const PreparedOrigin &) = delete;
        PreparedOrigin &operator=(const PreparedOrigin &) = delete;
        PreparedOrigin &operator=(PreparedOrigin &&) = delete;
    private:
        friend class AnyTreeNode;
        explicit PreparedOrigin(Origin value) noexcept : origin_(std::move(value)) {}
        Origin origin_;
    };
    static PreparedOrigin capture_origin() { return PreparedOrigin(prepare_origin(CurrentOrigin::get())); }
public:
    virtual ~AnyTreeNode() = default;
    void Trace(cppgc::Visitor *visitor) const override {
        if (tags_) for (const auto &entry : *tags_) entry.second->Trace(visitor);
    }
    Origin origin() const { return origin_; }
    virtual std::string node_name() const = 0;
    virtual std::string class_name() const { return node_name(); }
    virtual std::string arg_string(int32_t max_fields) const = 0;
    virtual std::string code_arguments() const = 0;
    virtual JsonFields json_fields() const = 0; // Field values are compiler-owned JSON, never row data.
    virtual std::vector<AnyPtr> display_children() const = 0;
    virtual std::vector<AnyPtr> inner_children() const { return {}; }
    virtual size_t hash_code() const = 0;
    virtual std::string simple_string(int32_t max_fields = 25) const {
        const auto args = arg_string(max_fields);
        return node_name() + (args.empty() ? "" : " " + args);
    }
    virtual std::string simple_string_with_node_id() const { return simple_string(); }
    virtual std::string verbose_string(int32_t max_fields) const { return simple_string(max_fields); }
    virtual std::string verbose_string_with_suffix(int32_t max_fields) const { return verbose_string(max_fields); }
    std::string as_code() const;
    using TreeStringAppend = TreeStringAppendFunction;
    using LastChildren = TreeStringLastChildren::Ptr;
    // The default reads SQLConf at this call, independently of node lifetime.
    std::string tree_string(bool verbose = true, bool suffix = false) const;
    std::string tree_string(bool verbose, bool suffix, int32_t max_fields,
                            bool print_node_id = false,
                            std::optional<size_t> maximum_length = std::nullopt) const;
    virtual void tree_string(TreeStringAppend append, bool verbose, bool add_suffix,
                             int32_t max_fields, bool print_operator_id) const;
    // Prefer callback dispatch for callable arguments, including noncapturing
    // lambdas that would otherwise also be convertible to the bool facade.
    template<class Append, std::enable_if_t<
        std::is_invocable_r_v<void, Append &, const std::string &> &&
        !std::is_same_v<std::decay_t<Append>, TreeStringAppend>, int> = 0>
    void tree_string(Append &&append, bool verbose, bool add_suffix,
                     int32_t max_fields, bool print_operator_id) const {
        const TreeStringAppend stable(std::forward<Append>(append));
        tree_string(stable, verbose, add_suffix, max_fields, print_operator_id);
    }
    virtual void generate_tree_string(int32_t depth, LastChildren last_children,
                                      TreeStringAppend append, bool verbose,
                                      std::string prefix, bool add_suffix,
                                      int32_t max_fields, bool print_node_id, int32_t indent = 0) const;
    // C++ cannot place default arguments before mandatory maxFields/printNodeId.
    void generate_tree_string(int32_t depth, LastChildren last_children,
                               TreeStringAppend append, bool verbose,
                               int32_t max_fields, bool print_node_id, int32_t indent = 0) const {
        generate_tree_string(depth, last_children, append, verbose, "", false, max_fields, print_node_id, indent);
    }
    std::string numbered_tree_string() const;
    AnyPtr node_numbered(int64_t number) const;
    std::string to_json() const;
    std::string pretty_json() const;
    bool tags_empty() const {
        (void)this->local_self<AnyTreeNode>();
        std::lock_guard<std::mutex> lock(metadata_mutex_);
        return !tags_ || tags_->empty();
    }
    template<class T> void set_tag_value(const TreeNodeTag<T> &tag, T value) const {
        auto access = CurrentAccess::get();
        (void)this->local_self<AnyTreeNode>();
        std::lock_guard<std::mutex> lock(metadata_mutex_);
        if (!tags_) tags_ = std::make_unique<PlanningTagMap>();
        auto prepared = std::make_unique<TypedPlanningTagEntry<T>>(TagCodec<T>::prepare(access, value));
        (*tags_)[tag.name] = std::move(prepared);
    }
    template<class T> std::optional<T> get_tag_value(const TreeNodeTag<T> &tag) const {
        auto access = CurrentAccess::get();
        (void)this->local_self<AnyTreeNode>();
        std::lock_guard<std::mutex> lock(metadata_mutex_);
        if (!tags_) return {};
        const auto found = tags_->find(tag.name);
        if (found == tags_->end()) return {};
        auto *entry = dynamic_cast<const TypedPlanningTagEntry<T> *>(found->second.get());
        if (!entry) throw std::bad_cast();
        return entry->read(access);
    }
    template<class T> void unset_tag_value(const TreeNodeTag<T> &tag) const {
        (void)this->local_self<AnyTreeNode>();
        std::lock_guard<std::mutex> lock(metadata_mutex_);
        if (tags_) tags_->erase(tag.name);
    }
    virtual void copy_tags_from(const AnyTreeNode &other) const {
        (void)this->local_self<AnyTreeNode>();
        (void)other.local_self<AnyTreeNode>();
        if (this == &other) return;
        std::scoped_lock lock(metadata_mutex_, other.metadata_mutex_);
        if ((!tags_ || tags_->empty()) && other.tags_ && !other.tags_->empty())
            {
            auto copied = std::make_unique<PlanningTagMap>();
            for (const auto &entry : *other.tags_) copied->emplace(entry.first, entry.second->clone());
            tags_ = std::move(copied);
        }
    }
    static std::string quote_json(const std::string &text);
protected:
    explicit AnyTreeNode(PlanningOwnerAccess &access, PreparedOrigin &&prepared) noexcept
        : execution::PlanningHeapObject(access), origin_(std::move(prepared.origin_)) {
        static_assert(std::is_nothrow_move_constructible_v<Origin>);
        static_assert(std::is_nothrow_default_constructible_v<std::mutex>);
    }
    virtual AnyPtr any_self() const = 0;
    void mark_rule_as_ineffective(RuleId rule) const {
        if (!rule.known()) return;
        std::lock_guard<std::mutex> lock(metadata_mutex_);
        if (!ineffective_) ineffective_ = std::make_unique<std::bitset<RuleId::capacity>>();
        ineffective_->set(static_cast<size_t>(rule.value()));
    }
    bool is_rule_ineffective(RuleId rule) const {
        if (!rule.known()) return false;
        std::lock_guard<std::mutex> lock(metadata_mutex_);
        return ineffective_ && ineffective_->test(static_cast<size_t>(rule.value()));
    }
private:
    const Origin origin_;
    mutable std::mutex metadata_mutex_;
    mutable std::unique_ptr<PlanningTagMap> tags_;
    mutable std::unique_ptr<std::bitset<RuleId::capacity>> ineffective_;
};

template<class BaseType> class TreeNode : public AnyTreeNode {
public:
    using TreeBase = BaseType;
    using Ptr = execution::PlanningBorrow<const BaseType>;
    using Children = std::vector<Ptr>;
    using Rule = std::function<std::optional<Ptr>(const Ptr &)>;
    using Condition = std::function<bool(const TreePatternBits &)>;
    using MultiRule = PlanningClosure<std::optional<PlanningSequence<Ptr>>(const Ptr &)>;
    using MultiCondition = PlanningClosure<bool(const TreePatternBits &)>;
    virtual PlanningChildrenView<const BaseType> children() const = 0;
    bool fast_equals(const BaseType &other) const {
        if (this == &other) return true;
        if (typeid(*this) != typeid(other) || !same_parameters(other)) return false;
        const auto left = children();
        const auto right = other.children();
        const auto count = left.size();
        if (count != right.size()) return false;
        for (size_t index = 0; index < count; ++index)
            if (!left[index]->fast_equals(*right[index])) return false;
        return true;
    }
    size_t hash_code() const final {
        std::call_once(hash_once_, [&] {
            hash_ = std::type_index(typeid(*this)).hash_code();
            hash_ ^= parameter_hash() + (hash_ << 6) + (hash_ >> 2);
            for (const auto &child : children()) hash_ ^= child->hash_code() + (hash_ << 6) + (hash_ >> 2);
        });
        return hash_;
    }
    size_t height() const {
        std::call_once(height_once_, [&] { height_ = 1; for (const auto &child : children()) height_ = std::max(height_, child->height() + 1); });
        return height_;
    }
    bool contains_child(const Ptr &node) const {
        return std::any_of(children().begin(), children().end(), [&](const auto &child) { return child->fast_equals(*node); });
    }
    // Intrinsic node identity only; unlike subtree bits this never imports
    // expression-owned subquery plan patterns into the current scope.
    bool has_own_pattern(TreePattern pattern) const {
        const auto patterns = node_patterns();
        return std::find(patterns.begin(),patterns.end(),pattern) != patterns.end();
    }
    const TreePatternBits &tree_pattern_bits() const {
        std::call_once(pattern_once_, [&] { pattern_bits_ = compute_pattern_bits(); });
        return pattern_bits_;
    }
    Ptr with_new_children(Children replacement) const {
        validate_children(replacement);
        const auto original = children();
        if (original.size() != replacement.size()) throw std::invalid_argument("Incorrect number of children");
        bool same = true;
        for (size_t index = 0; index < replacement.size(); ++index) same &= original[index]->fast_equals(*replacement[index]);
        if (same) return self();
        return copy_children_without_context(std::move(replacement));
    }
    Ptr make_copy(Children replacement) const {
        validate_children(replacement);
        return with_make_copy_context([&] { return copy_children_without_context(std::move(replacement)); });
    }
    virtual Ptr clone() const {
        Children copies;
        for (const auto &child : children()) copies.push_back(child->clone());
        // Source clone calls TreeNode's private two-argument makeCopy,
        // bypassing SparkPlan's public single-argument Session override.
        return copy_children_without_context(std::move(copies));
    }
    virtual Ptr map_children(const std::function<Ptr(const Ptr &)> &function) const {
        Children output;
        for (const auto &child : children()) output.push_back(function(child));
        return with_new_children(std::move(output));
    }
    Ptr find(const std::function<bool(const Ptr &)> &predicate) const {
        if (predicate(self())) return self();
        for (const auto &child : children()) if (auto found = child->find(predicate)) return found;
        return {};
    }
    bool exists(const std::function<bool(const Ptr &)> &predicate) const { return bool(find(predicate)); }
    void foreach(const std::function<void(const Ptr &)> &function) const {
        function(self()); for (const auto &child : children()) child->foreach(function);
    }
    void foreach_up(const std::function<void(const Ptr &)> &function) const {
        for (const auto &child : children()) child->foreach_up(function); function(self());
    }
    template<class F> auto map(F function) const -> std::vector<decltype(function(std::declval<Ptr>()))> {
        std::vector<decltype(function(std::declval<Ptr>()))> output;
        foreach([&](const Ptr &node) { output.push_back(function(node)); }); return output;
    }
    template<class F> auto flat_map(F function) const -> decltype(function(std::declval<Ptr>())) {
        decltype(function(std::declval<Ptr>())) output;
        foreach([&](const Ptr &node) { auto values = function(node); output.insert(output.end(), values.begin(), values.end()); }); return output;
    }
    template<class T, class F> std::vector<T> collect(F function) const {
        std::vector<T> output;
        foreach([&](const Ptr &node) { if (auto value = function(node)) output.push_back(*value); }); return output;
    }
    template<class T, class F> std::optional<T> collect_first(F function) const {
        if (auto value = function(self())) return value;
        for (const auto &child : children()) if (auto value = child->template collect_first<T>(function)) return value;
        return {};
    }
    Children collect_leaves() const { return collect<Ptr>([](const Ptr &node) -> std::optional<Ptr> { if (node->children().empty()) return node; return {}; }); }
    Ptr transform(const Rule &rule) const { return transform_down(rule); }
    Ptr transform_down(const Rule &rule) const { return transform_down_with_pruning(always_process, unknown_rule_id, rule); }
    Ptr transform_up(const Rule &rule) const { return transform_up_with_pruning(always_process, unknown_rule_id, rule); }
    Ptr transform_with_pruning(const Condition &condition, RuleId id, const Rule &rule) const {
        return transform_down_with_pruning(condition, id, rule);
    }
    virtual Ptr transform_down_with_pruning(const Condition &condition, RuleId id, const Rule &rule) const {
        if (!condition(tree_pattern_bits()) || is_rule_ineffective(id)) return self();
        const auto current = self();
        auto after = apply_rule(rule, current);
        if (fast_equals(*after)) {
            auto rewritten = map_children([&](const Ptr &child) { return child->transform_down_with_pruning(condition, id, rule); });
            if (id.known()) {
                if (rewritten == current) mark_rule_as_ineffective(id);
            } else {
                // Even without a rule cache, validate the returned borrow in this frame.
                require_node(rewritten);
            }
            return rewritten;
        }
        after->copy_tags_from(*this);
        return after->map_children([&](const Ptr &child) { return child->transform_down_with_pruning(condition, id, rule); });
    }
    virtual Ptr transform_up_with_pruning(const Condition &condition, RuleId id, const Rule &rule) const {
        if (!condition(tree_pattern_bits()) || is_rule_ineffective(id)) return self();
        auto after_children = map_children([&](const Ptr &child) { return child->transform_up_with_pruning(condition, id, rule); });
        const auto current = self();
        auto after = apply_rule(rule, fast_equals(*after_children) ? current : after_children);
        if (after == current) mark_rule_as_ineffective(id);
        else after->copy_tags_from(*this);
        return after;
    }
    Ptr transform_up_with_before_and_after_rule_on_children(const std::function<bool(const Ptr &)> &condition, RuleId id,
            const std::function<std::optional<Ptr>(const Ptr &, const Ptr &)> &rule) const {
        const auto current = self();
        if (!condition(current) || is_rule_ineffective(id)) return current;
        auto children_after = map_children([&](const Ptr &child) {
            return child->transform_up_with_before_and_after_rule_on_children(condition, id, rule);
        });
        auto after = CurrentOrigin::with_origin(origin(), [&] { return rule(current, children_after).value_or(children_after); });
        require_node(after);
        if (after == current) mark_rule_as_ineffective(id);
        else after->copy_tags_from(*this);
        return after;
    }
    PlanningSequence<Ptr> multi_transform_down(const MultiRule &rule) const {
        auto access = CurrentAccess::get();
        auto condition = MultiCondition::make(access, std::tuple<>{},
            [](PlanningOwnerAccess &, const std::tuple<> &, const TreePatternBits &bits) { return always_process(bits); });
        return multi_transform_down_with_pruning(std::move(condition), unknown_rule_id, rule);
    }
    PlanningSequence<Ptr> multi_transform_down_with_pruning(MultiCondition condition, RuleId id, MultiRule rule) const {
        auto access = CurrentAccess::get();
        if (!condition(tree_pattern_bits()) || is_rule_ineffective(id)) return PlanningSequence<Ptr>::singleton(access, self());
        auto alternatives = CurrentOrigin::with_origin(origin(), [&] { return rule(self()); });
        if (!alternatives) { mark_rule_as_ineffective(id); alternatives = PlanningSequence<Ptr>::singleton(access, self()); }
        else if (alternatives->empty()) return PlanningSequence<Ptr>::empty_sequence(access);
        using RootCapture = std::tuple<Ptr>;
        using RuleCaptures = std::tuple<MultiCondition, int, MultiRule>;
        return alternatives->template map<Ptr>(access, RootCapture(self()),
            [](PlanningOwnerAccess &, const RootCapture &data, const Ptr &after) -> Ptr {
                require_node(after);
                const auto &root = std::get<0>(data);
                if (root->fast_equals(*after)) return root;
                after->copy_tags_from(*root); return after;
            }).template flat_map<Ptr>(access, RuleCaptures(condition, id.value(), rule),
            [](PlanningOwnerAccess &owner, const RuleCaptures &data, const Ptr &after) {
                using Provider = PlanningClosure<PlanningSequence<Ptr>()>;
                using ChildCaptures = std::tuple<Ptr, MultiCondition, int, MultiRule>;
                std::vector<Provider> providers;
                for (auto child : after->children()) {
                    providers.push_back(Provider::make(owner,
                        ChildCaptures(child, std::get<0>(data), std::get<1>(data), std::get<2>(data)),
                        [](PlanningOwnerAccess &, const ChildCaptures &captured) {
                            return std::get<0>(captured)->multi_transform_down_with_pruning(
                                std::get<1>(captured), RuleId(std::get<2>(captured)), std::get<3>(captured));
                        }));
                }
                return generate_planning_cartesian_product<Ptr>(owner, std::move(providers)).template map<Ptr>(owner, RootCapture(after),
                    [](PlanningOwnerAccess &, const RootCapture &captured, const Children &children) {
                        return std::get<0>(captured)->with_new_children(children);
                    });
            });
    }
    std::vector<AnyPtr> display_children() const final { return {children().begin(), children().end()}; }
protected:
    explicit TreeNode(PlanningOwnerAccess &access, PreparedOrigin &&prepared) noexcept : AnyTreeNode(access, std::move(prepared)) {
        static_assert(std::is_nothrow_default_constructible_v<std::once_flag>);
        static_assert(std::is_nothrow_default_constructible_v<TreePatternBits>);
    }
    static bool always_process(const TreePatternBits &) { return true; }
    Ptr self() const { return this->template local_self<BaseType>(); }
    AnyPtr any_self() const final { return self(); }
    virtual bool same_parameters(const BaseType &) const = 0;
    virtual size_t parameter_hash() const = 0;
    // C++ replacement for Scala Product/reflective makeCopy/otherCopyArgs.
    // Concrete nodes copy every non-child parameter unchanged. Only declared
    // children are replaced or deep-cloned; inner/non-child references stay shared.
    virtual Ptr copy_with_children(Children) const = 0;
    // Transient lexical hook for the source public makeCopy only. No callback
    // is retained. clone/withNewChildren deliberately bypass this context.
    virtual Ptr with_make_copy_context(const std::function<Ptr()> &copy) const { return copy(); }
    virtual std::vector<TreePattern> node_patterns() const { return {}; }
    virtual TreePatternBits compute_pattern_bits() const {
        TreePatternBits result;
        for (auto pattern : node_patterns()) result.add(pattern);
        for (const auto &child : children()) result.merge(child->tree_pattern_bits());
        return result;
    }
private:
    Ptr copy_children_without_context(Children replacement) const {
        return CurrentOrigin::with_origin(origin(), [&] {
            auto result = copy_with_children(std::move(replacement));
            require_node(result);
            result->copy_tags_from(*this);
            return result;
        });
    }
    static void require_node(const Ptr &node) { if (!node) throw std::invalid_argument("Catalyst tree rule/copy returned a null node"); }
    static void validate_children(const Children &children) { for (const auto &child : children) require_node(child); }
    Ptr apply_rule(const Rule &rule, const Ptr &input) const {
        auto after = CurrentOrigin::with_origin(origin(), [&] { return rule(input).value_or(input); });
        require_node(after); return after;
    }
    mutable std::once_flag hash_once_, height_once_, pattern_once_;
    mutable size_t hash_ = 0, height_ = 0;
    mutable TreePatternBits pattern_bits_;
};

template<class BaseType, size_t Arity> class FixedArityLike : public BaseType {
public:
    // A composed trait may inherit the tree family from a more distant base.
    using Ptr = typename BaseType::Ptr;
    using Children = typename BaseType::Children;
protected:
    using PreparedOrigin = typename BaseType::PreparedOrigin;
    class PreparedChildren final {
    public:
        PreparedChildren(PreparedChildren &&) noexcept = default;
        PreparedChildren(const PreparedChildren &) = delete;
    private:
        friend class FixedArityLike;
        explicit PreparedChildren(std::vector<cppgc::Member<const typename BaseType::TreeBase>> children) noexcept
            : children_(std::move(children)) {}
        std::vector<cppgc::Member<const typename BaseType::TreeBase>> children_;
    };
    static PreparedChildren prepare_children(PlanningOwnerAccess &access, Children children) {
        if (children.size() != Arity) throw std::invalid_argument("Incorrect number of children");
        std::vector<cppgc::Member<const typename BaseType::TreeBase>> stored;
        stored.reserve(children.size());
        for (const auto &child : children) {
            if (!child) throw std::invalid_argument("null Catalyst child");
            stored.push_back(access.member(child));
        }
        return PreparedChildren(std::move(stored));
    }
public:
    PlanningChildrenView<const typename BaseType::TreeBase> children() const final { return this->member_view(children_.template get<0>()); }
    Ptr map_children(const std::function<Ptr(const Ptr &)> &function) const final {
        // Spark 4.0.1 LeafLike/UnaryLike/BinaryLike avoid rebuilding an
        // unchanged fixed-arity child sequence. Authenticate the parent before
        // reading its stored Members; keep all intermediate results pinned.
        if constexpr (Arity == 0) {
            return this->self();
        } else if constexpr (Arity == 1 || Arity == 2) {
            auto self = this->self();
            auto access = CurrentAccess::get();
            const auto &stored = children_.template get<0>();
            auto left = access.local(stored[0]);
            auto new_left = function(left);
            if (!new_left) throw std::invalid_argument("Catalyst mapChildren returned a null node");
            const bool same_left = left->fast_equals(*new_left);
            if constexpr (Arity == 1) {
                if (same_left) return self;
                return this->with_new_children({std::move(new_left)});
            } else {
                if (same_left) new_left = left;
                auto right = access.local(stored[1]);
                auto new_right = function(right);
                if (!new_right) throw std::invalid_argument("Catalyst mapChildren returned a null node");
                const bool same_right = right->fast_equals(*new_right);
                if (same_left && same_right) return self;
                if (same_right) new_right = right;
                return this->with_new_children({std::move(new_left), std::move(new_right)});
            }
        }
        Children replacement;
        for (auto child : children()) {
            auto after = function(child);
            if (!after) throw std::invalid_argument("Catalyst mapChildren returned a null node");
            replacement.push_back(child->fast_equals(*after) ? child : after);
        }
        return this->with_new_children(std::move(replacement));
    }
    void Trace(cppgc::Visitor *visitor) const override { BaseType::Trace(visitor); children_.Trace(visitor); }
protected:
    Ptr child_at(size_t index) const {
        auto parent = this->self(); // Reject foreign/stale parent before reading its storage.
        return CurrentAccess::get().local(children_.template get<0>().at(index));
    }
    FixedArityLike(PlanningOwnerAccess &access, PreparedOrigin &&origin, PreparedChildren &&prepared) noexcept
        : BaseType(access, std::move(origin)), children_(std::make_tuple(std::move(prepared.children_))) {}
    template<class... Args>
    FixedArityLike(PlanningOwnerAccess &access, PreparedChildren &&prepared, Args &&...args) noexcept
        : BaseType(access, std::forward<Args>(args)...), children_(std::make_tuple(std::move(prepared.children_))) {}
private:
    PlanningFields<std::vector<cppgc::Member<const typename BaseType::TreeBase>>> children_;
};

template<class BaseType> class LeafLike : public FixedArityLike<BaseType, 0> {
protected:
    using FixedArityLike<BaseType, 0>::FixedArityLike;
};
template<class BaseType> class UnaryLike : public FixedArityLike<BaseType, 1> {
protected:
    using FixedArityLike<BaseType, 1>::FixedArityLike;
public:
    auto child() const { return this->child_at(0); }
};
template<class BaseType> class BinaryLike : public FixedArityLike<BaseType, 2> {
protected:
    using FixedArityLike<BaseType, 2>::FixedArityLike;
public:
    auto left() const { return this->child_at(0); }
    auto right() const { return this->child_at(1); }
};
template<class BaseType> class TernaryLike : public FixedArityLike<BaseType, 3> {
protected:
    using FixedArityLike<BaseType, 3>::FixedArityLike;
public:
    auto first() const { return this->children()[0]; }
    auto second() const { return this->children()[1]; }
    auto third() const { return this->children()[2]; }
};
template<class BaseType> class QuaternaryLike : public FixedArityLike<BaseType, 4> {
protected:
    using FixedArityLike<BaseType, 4>::FixedArityLike;
public:
    auto first() const { return this->children()[0]; }
    auto second() const { return this->children()[1]; }
    auto third() const { return this->children()[2]; }
    auto fourth() const { return this->children()[3]; }
};

struct TreeNodeRef {
    AnyTreeNode::AnyPtr node;
    bool operator==(const TreeNodeRef &other) const { return CurrentAccess::get().same_identity(node, other.node); }
    size_t hash_code() const { return node ? node->hash_code() : 0; }
};
} // namespace lemo::catalyst
