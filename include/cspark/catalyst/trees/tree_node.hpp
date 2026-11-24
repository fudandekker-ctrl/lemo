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
#include "cspark/catalyst/trees/origin.hpp"
#include "cspark/catalyst/trees/tree_patterns.hpp"
#include "cspark/catalyst/trees/lazy_sequence.hpp"
#include "cspark/catalyst/rules/rule_id.hpp"
#include <algorithm>
#include "cspark/catalyst/trees/planning_children_view.hpp"
#include "cspark/catalyst/trees/planning_tags.hpp"
#include <bitset>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <limits>
#include <sstream>
#include <stdexcept>
#include <typeindex>
#include <type_traits>
#include <utility>
#include <vector>

namespace cspark::catalyst {
using execution::PlanningOwnerAccess;
using execution::CurrentAccess;

// StringUtils.PlanStringConcat adapted to an ostream sink. It counts the
// complete rendering while retaining only the configured prefix.
class PlanStringBuffer : public std::streambuf {
public:
    explicit PlanStringBuffer(size_t maximum) : capacity_(maximum > 30 ? maximum - 30 : 0) {}
    std::string result() const {
        if (length_ < capacity_) return prefix_;
        return prefix_ + (capacity_ ? "... " + std::to_string(length_ - capacity_) + " more characters" :
            "Truncated plan of " + std::to_string(length_) + " characters");
    }
protected:
    std::streamsize xsputn(const char *text, std::streamsize count) override {
        if (count <= 0) return count;
        const auto available = capacity_ - prefix_.size();
        prefix_.append(text, std::min(available, static_cast<size_t>(count)));
        constexpr size_t limit = static_cast<size_t>(std::numeric_limits<int32_t>::max()) - 15;
        length_ = std::min(limit, length_ + std::min(limit, static_cast<size_t>(count)));
        return count;
    }
    int overflow(int c) override {
        if (c == traits_type::eof()) return traits_type::not_eof(c);
        const char value = static_cast<char>(c);
        xsputn(&value, 1);
        return c;
    }
private:
    size_t capacity_, length_ = 0;
    std::string prefix_;
};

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
    virtual std::string arg_string(size_t max_fields) const = 0;
    virtual std::string code_arguments() const = 0;
    virtual JsonFields json_fields() const = 0; // Field values are compiler-owned JSON, never row data.
    virtual std::vector<AnyPtr> display_children() const = 0;
    virtual std::vector<AnyPtr> inner_children() const { return {}; }
    virtual size_t hash_code() const = 0;
    virtual std::string simple_string(size_t max_fields = 25) const {
        const auto args = arg_string(max_fields);
        return node_name() + (args.empty() ? "" : " " + args);
    }
    virtual std::string simple_string_with_node_id() const { return simple_string(); }
    virtual std::string verbose_string(size_t max_fields) const { return simple_string(max_fields); }
    virtual std::string verbose_string_with_suffix(size_t max_fields) const { return verbose_string(max_fields); }
    std::string as_code() const { return node_name() + "(" + code_arguments() + ")"; }
    std::string tree_string(bool verbose = true, bool suffix = false, size_t max_fields = 25,
                            bool print_node_id = false,
                            size_t maximum_length = static_cast<size_t>(std::numeric_limits<int32_t>::max()) - 15) const {
        PlanStringBuffer buffer(maximum_length);
        std::ostream output(&buffer);
        std::vector<bool> last;
        generate_tree_string(0, last, output, verbose, suffix, max_fields, print_node_id);
        return buffer.result();
    }
    std::string numbered_tree_string() const {
        std::istringstream input(tree_string());
        std::ostringstream output;
        std::string line;
        size_t index = 0;
        while (std::getline(input, line)) {
            if (index) output << '\n';
            if (index < 10) output << '0';
            output << index++ << ' ' << line;
        }
        return output.str();
    }
    AnyPtr node_numbered(int64_t number) const {
        if (number < 0) return {};
        if (number == 0) return any_self();
        --number;
        const auto find = [&](const auto &self, const AnyPtr &node) -> AnyPtr {
            if (number == 0) return node;
            --number;
            for (const auto &child : node->inner_children()) if (auto found = self(self, child)) return found;
            for (const auto &child : node->display_children()) if (auto found = self(self, child)) return found;
            return {};
        };
        for (const auto &child : inner_children()) if (auto found = find(find, child)) return found;
        for (const auto &child : display_children()) if (auto found = find(find, child)) return found;
        return {};
    }
    std::string to_json() const {
        std::string output = "[";
        const auto visit = [&](const auto &self, const AnyTreeNode &node) -> void {
            if (output.size() > 1) output += ',';
            const auto children = node.display_children();
            output += "{\"class\":" + quote_json(node.class_name()) + ",\"num-children\":" + std::to_string(children.size());
            for (const auto &field : node.json_fields()) output += ',' + quote_json(field.first) + ':' + field.second;
            output += '}';
            for (const auto &child : children) self(self, *child);
        };
        visit(visit, *this);
        return output + ']';
    }
    std::string pretty_json() const {
        std::string output;
        size_t depth = 0;
        bool quoted = false, escaped = false;
        const auto newline = [&] { output += '\n'; output.append(depth * 2, ' '); };
        for (char c : to_json()) {
            if (quoted) {
                output += c;
                if (escaped) escaped = false;
                else if (c == '\\') escaped = true;
                else if (c == '"') quoted = false;
            } else if (c == '"') { quoted = true; output += c; }
            else if (c == '[' || c == '{') { output += c; ++depth; newline(); }
            else if (c == ']' || c == '}') { --depth; newline(); output += c; }
            else if (c == ',') { output += c; newline(); }
            else if (c == ':') output += ": ";
            else output += c;
        }
        return output;
    }
    bool tags_empty() const {
        (void)CurrentAccess::local_self(*this);
        std::lock_guard<std::mutex> lock(metadata_mutex_);
        return !tags_ || tags_->empty();
    }
    template<class T> void set_tag_value(const TreeNodeTag<T> &tag, T value) const {
        auto access = CurrentAccess::get();
        (void)CurrentAccess::local_self(*this);
        std::lock_guard<std::mutex> lock(metadata_mutex_);
        if (!tags_) tags_ = std::make_unique<PlanningTagMap>();
        auto prepared = std::make_unique<TypedPlanningTagEntry<T>>(TagCodec<T>::prepare(access, value));
        (*tags_)[tag.name] = std::move(prepared);
    }
    template<class T> std::optional<T> get_tag_value(const TreeNodeTag<T> &tag) const {
        auto access = CurrentAccess::get();
        (void)CurrentAccess::local_self(*this);
        std::lock_guard<std::mutex> lock(metadata_mutex_);
        if (!tags_) return {};
        const auto found = tags_->find(tag.name);
        if (found == tags_->end()) return {};
        auto *entry = dynamic_cast<const TypedPlanningTagEntry<T> *>(found->second.get());
        if (!entry) throw std::bad_cast();
        return entry->read(access);
    }
    template<class T> void unset_tag_value(const TreeNodeTag<T> &tag) const {
        (void)CurrentAccess::local_self(*this);
        std::lock_guard<std::mutex> lock(metadata_mutex_);
        if (tags_) tags_->erase(tag.name);
    }
    virtual void copy_tags_from(const AnyTreeNode &other) const {
        (void)CurrentAccess::local_self(*this);
        (void)CurrentAccess::local_self(other);
        if (this == &other) return;
        std::scoped_lock lock(metadata_mutex_, other.metadata_mutex_);
        if ((!tags_ || tags_->empty()) && other.tags_ && !other.tags_->empty())
            {
            auto copied = std::make_unique<PlanningTagMap>();
            for (const auto &entry : *other.tags_) copied->emplace(entry.first, entry.second->clone());
            tags_ = std::move(copied);
        }
    }
    static std::string quote_json(const std::string &text) {
        constexpr char hex[] = "0123456789abcdef";
        std::string output = "\"";
        for (unsigned char c : text) {
            if (c == '\\' || c == '"') { output += '\\'; output += static_cast<char>(c); }
            else if (c < 0x20) { output += "\\u00"; output += hex[c >> 4]; output += hex[c & 15]; }
            else output += static_cast<char>(c);
        }
        return output + '"';
    }
protected:
    explicit AnyTreeNode(PlanningOwnerAccess &access, PreparedOrigin &&prepared) noexcept
        : execution::PlanningHeapObject(access), origin_(std::move(prepared.origin_)) {
        static_assert(std::is_nothrow_move_constructible_v<Origin>);
        static_assert(std::is_nothrow_default_constructible_v<std::mutex>);
    }
    template<class T> PlanningChildrenView<T> member_view(const std::vector<cppgc::Member<T>> &storage) const {
        auto access = CurrentAccess::get();
        return PlanningChildrenView<T>(access.template cast<const execution::PlanningHeapObject>(any_self()), storage);
    }
    template<class T> PlanningChildrenView<T> member_view(std::vector<cppgc::Member<T>> &&) const = delete;
    template<class T> PlanningChildrenView<T> member_view(const std::vector<cppgc::Member<T>> &&) const = delete;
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
    void generate_tree_string(size_t depth, std::vector<bool> &last, std::ostream &output,
                              bool verbose, bool suffix, size_t fields, bool print_id) const {
        if (depth) {
            for (size_t index = 0; index + 1 < last.size(); ++index) output << (last[index] ? "   " : ":  ");
            output << (last.back() ? "+- " : ":- ");
        }
        output << (verbose ? (suffix ? verbose_string_with_suffix(fields) : verbose_string(fields)) :
            print_id ? simple_string_with_node_id() : simple_string(fields)) << '\n';
        const auto children = display_children();
        const auto inner = inner_children();
        for (size_t index = 0; index < inner.size(); ++index) {
            last.push_back(children.empty()); last.push_back(index + 1 == inner.size());
            inner[index]->generate_tree_string(depth + 2, last, output, verbose, suffix, fields, print_id);
            last.pop_back(); last.pop_back();
        }
        for (size_t index = 0; index < children.size(); ++index) {
            last.push_back(index + 1 == children.size());
            children[index]->generate_tree_string(depth + 1, last, output, verbose, suffix, fields, print_id);
            last.pop_back();
        }
    }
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
        if (typeid(*this) != typeid(other) || !same_parameters(other) || children().size() != other.children().size()) return false;
        for (size_t index = 0; index < children().size(); ++index)
            if (!children()[index]->fast_equals(*other.children()[index])) return false;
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
        if (children().size() != replacement.size()) throw std::invalid_argument("Incorrect number of children");
        bool same = true;
        for (size_t index = 0; index < children().size(); ++index) same &= children()[index]->fast_equals(*replacement[index]);
        if (same) return self();
        return make_copy(std::move(replacement));
    }
    Ptr make_copy(Children replacement) const {
        validate_children(replacement);
        return CurrentOrigin::with_origin(origin(), [&] {
            auto result = copy_with_children(std::move(replacement));
            require_node(result);
            result->copy_tags_from(*this);
            return result;
        });
    }
    virtual Ptr clone() const {
        Children copies;
        for (const auto &child : children()) copies.push_back(child->clone());
        return make_copy(std::move(copies));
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
        auto after = apply_rule(rule, self());
        if (fast_equals(*after)) {
            auto rewritten = map_children([&](const Ptr &child) { return child->transform_down_with_pruning(condition, id, rule); });
            if (CurrentAccess::get().same_identity(rewritten, self())) mark_rule_as_ineffective(id);
            return rewritten;
        }
        after->copy_tags_from(*this);
        return after->map_children([&](const Ptr &child) { return child->transform_down_with_pruning(condition, id, rule); });
    }
    virtual Ptr transform_up_with_pruning(const Condition &condition, RuleId id, const Rule &rule) const {
        if (!condition(tree_pattern_bits()) || is_rule_ineffective(id)) return self();
        auto after_children = map_children([&](const Ptr &child) { return child->transform_up_with_pruning(condition, id, rule); });
        auto after = apply_rule(rule, fast_equals(*after_children) ? self() : after_children);
        if (CurrentAccess::get().same_identity(after, self())) mark_rule_as_ineffective(id);
        else after->copy_tags_from(*this);
        return after;
    }
    Ptr transform_up_with_before_and_after_rule_on_children(const std::function<bool(const Ptr &)> &condition, RuleId id,
            const std::function<std::optional<Ptr>(const Ptr &, const Ptr &)> &rule) const {
        if (!condition(self()) || is_rule_ineffective(id)) return self();
        auto children_after = map_children([&](const Ptr &child) {
            return child->transform_up_with_before_and_after_rule_on_children(condition, id, rule);
        });
        auto after = CurrentOrigin::with_origin(origin(), [&] { return rule(self(), children_after).value_or(children_after); });
        require_node(after);
        if (CurrentAccess::get().same_identity(after, self())) mark_rule_as_ineffective(id);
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
                return generate_cartesian_product<Ptr>(owner, std::move(providers)).template map<Ptr>(owner, RootCapture(after),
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
    Ptr self() const { return CurrentAccess::local_self(static_cast<const BaseType &>(*this)); }
    AnyPtr any_self() const final { return self(); }
    virtual bool same_parameters(const BaseType &) const = 0;
    virtual size_t parameter_hash() const = 0;
    // C++ replacement for Scala Product/reflective makeCopy/otherCopyArgs.
    // Concrete nodes copy every non-child parameter unchanged. Only declared
    // children are replaced or deep-cloned; inner/non-child references stay shared.
    virtual Ptr copy_with_children(Children) const = 0;
    virtual std::vector<TreePattern> node_patterns() const { return {}; }
    virtual TreePatternBits compute_pattern_bits() const {
        TreePatternBits result;
        for (auto pattern : node_patterns()) result.add(pattern);
        for (const auto &child : children()) result.merge(child->tree_pattern_bits());
        return result;
    }
private:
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
    auto child() const { return this->children()[0]; }
};
template<class BaseType> class BinaryLike : public FixedArityLike<BaseType, 2> {
protected:
    using FixedArityLike<BaseType, 2>::FixedArityLike;
public:
    auto left() const { return this->children()[0]; }
    auto right() const { return this->children()[1]; }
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
} // namespace cspark::catalyst
