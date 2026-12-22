#include "gtest_runner.hpp"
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
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/trees/tree_node.hpp"
#include "lemo/catalyst/trees/query_context.hpp"
#include <iostream>
#include "lemo/sql/internal/sql_conf.hpp"
#include <thread>
#include <optional>

namespace lemo::catalyst {
struct FailingCopyTagValue { int value; };
template<> struct TagCodec<FailingCopyTagValue> {
    using Stored = int;
    inline static bool fail_copy = false; // Test-only fault, never a managed payload.
    static Stored prepare(PlanningOwnerAccess &, const FailingCopyTagValue &value) { return value.value; }
    static FailingCopyTagValue read(PlanningOwnerAccess &, const Stored &value) { return {value}; }
    static void trace(cppgc::Visitor *, const Stored &) {}
    static Stored copy(const Stored &value) {
        if (fail_copy) throw std::runtime_error("injected tag clone failure");
        return value;
    }
};
}


namespace {
using namespace lemo::catalyst;
static_assert(std::is_same_v<PlanningChildrenView<const lemo::execution::PlanningHeapObject>,
    lemo::execution::PlanningMemberView<const lemo::execution::PlanningHeapObject>>);
class Node : public TreeNode<Node> {
protected:
    Node(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept : TreeNode(access, std::move(origin)) {}
};
using Ptr = Node::Ptr;
using Children = Node::Children;
void check(bool value, const std::string &message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &message) {
    try { action(); }
    catch (const std::exception &error) { if (std::string(error.what()).find(message) != std::string::npos) return; throw; }
    throw std::runtime_error("missing expected error: " + message);
}
template<class T, class... Args> auto make_node(Args &&...args) {
    auto access = CurrentAccess::get();
    return NodeFactory<T>::make(access, std::forward<Args>(args)...);
}
class Number final : public LeafLike<Node> {
    friend struct lemo::catalyst::NodeFactory<Number>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<int> fields; };
    struct Prepared { GCArgs args; };
    static Prepared prepare(PlanningOwnerAccess &access, int value) {
        auto origin = capture_origin();
        auto children = prepare_children(access, {});
        return {{std::move(origin), std::move(children), std::make_tuple(value)}};
    }
public:
    Number(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafLike(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    ~Number() noexcept override { ++destroyed; }
    inline static unsigned destroyed = 0;
    int value() const { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafLike::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "Number"; }
    std::string arg_string(int32_t) const override { return std::to_string(value()); }
    std::string code_arguments() const override { return std::to_string(value()); }
    JsonFields json_fields() const override { return {{"value", std::to_string(value())}}; }
protected:
    bool same_parameters(const Node &other) const override { return value() == dynamic_cast<const Number &>(other).value(); }
    size_t parameter_hash() const override { return std::hash<int>{}(value()); }
    Ptr copy_with_children(Children children) const override {
        check(children.empty(), "Number cannot have children"); return make_node<Number>(value());
    }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::LITERAL}; }
private:
    PlanningFields<int> fields_;
};
class Pair final : public BinaryLike<Node> {
    friend struct lemo::catalyst::NodeFactory<Pair>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::string> fields; };
    struct Prepared { GCArgs args; };
    static Prepared prepare(PlanningOwnerAccess &access, Ptr left, Ptr right, std::string name = "Add") {
        auto origin = capture_origin();
        auto children = prepare_children(access, {std::move(left), std::move(right)});
        return {{std::move(origin), std::move(children), std::make_tuple(std::move(name))}};
    }
public:
    Pair(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BinaryLike(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { BinaryLike::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return fields_.get<0>(); }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return left()->as_code() + "," + right()->as_code(); }
    JsonFields json_fields() const override { return {{"left", "0"}, {"right", "1"}}; }
protected:
    bool same_parameters(const Node &other) const override { return fields_.get<0>() == dynamic_cast<const Pair &>(other).fields_.get<0>(); }
    size_t parameter_hash() const override { return std::hash<std::string>{}(fields_.get<0>()); }
    Ptr copy_with_children(Children children) const override {
        check(children.size() == 2, "Pair arity"); return make_node<Pair>(children[0], children[1], fields_.get<0>());
    }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::BINARY_ARITHMETIC}; }
private:
    PlanningFields<std::string> fields_;
};
class OptionalNode final : public Node {
    friend struct lemo::catalyst::NodeFactory<OptionalNode>;
    using Members = std::vector<cppgc::Member<const Node>>;
    struct GCArgs { PreparedOrigin origin; std::tuple<Members, cppgc::Member<const Node>> fields; };
    struct Prepared { GCArgs args; };
    static Prepared prepare(PlanningOwnerAccess &access, Children children = {}, Ptr non_child = {}) {
        auto origin = capture_origin();
        check(children.size() <= 1, "Optional arity");
        Members stored; stored.reserve(children.size());
        for (const auto &child : children) { check(bool(child), "null Catalyst child"); stored.push_back(access.member(child)); }
        return {{std::move(origin), std::make_tuple(std::move(stored), access.member(non_child))}};
    }
public:
    OptionalNode(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Node(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Node::Trace(visitor); fields_.Trace(visitor); }
    PlanningChildrenView<const Node> children() const override { return member_view(fields_.get<0>()); }
    std::vector<AnyPtr> inner_children() const override { auto inner = non_child(); return inner ? std::vector<AnyPtr>{inner} : std::vector<AnyPtr>{}; }
    Ptr non_child() const { return CurrentAccess::get().local(fields_.get<1>()); }
    std::string node_name() const override { return "Optional"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { auto values = children(); return values.empty() ? "None" : values[0]->as_code(); }
    JsonFields json_fields() const override { return {{"child", children().empty() ? "null" : "0"}}; }
protected:
    bool same_parameters(const Node &other) const override {
        const auto ref = dynamic_cast<const OptionalNode &>(other).non_child();
        const auto own = non_child();
        return (!ref && !own) || (ref && own && ref->fast_equals(*own));
    }
    size_t parameter_hash() const override { auto own = non_child(); return own ? own->hash_code() : 0; }
    Ptr copy_with_children(Children children) const override { return make_node<OptionalNode>(std::move(children), non_child()); }
private:
    PlanningFields<Members, cppgc::Member<const Node>> fields_;
};
template<size_t N> class FixedNode final : public FixedArityLike<Node, N> {
    using Base = FixedArityLike<Node, N>;
    using PreparedOrigin = typename Base::PreparedOrigin;
    using PreparedChildren = typename Base::PreparedChildren;
    friend struct lemo::catalyst::NodeFactory<FixedNode<N>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; };
    struct Prepared { GCArgs args; };
    static Prepared prepare(PlanningOwnerAccess &access, Children children) {
        auto origin = Base::capture_origin();
        auto stored = Base::prepare_children(access, std::move(children));
        return {{std::move(origin), std::move(stored)}};
    }
public:
    FixedNode(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children)) {}
    std::string node_name() const override { return "Fixed"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    AnyTreeNode::JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Node &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { return make_node<FixedNode>(std::move(children)); }
};
class PreparedUnary final : public UnaryLike<Node> {
    friend struct lemo::catalyst::NodeFactory<PreparedUnary>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; };
    struct Prepared { GCArgs args; };
    static Prepared prepare(PlanningOwnerAccess &access, Children children, std::optional<Origin> after_capture = {}) {
        auto origin = capture_origin();
        if (after_capture) CurrentOrigin::set(std::move(*after_capture));
        auto prepared_children = prepare_children(access, std::move(children));
        return {{std::move(origin), std::move(prepared_children)}};
    }
public:
    inline static unsigned constructed = 0;
    PreparedUnary(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryLike(access, std::move(args.origin), std::move(args.children)) { ++constructed; }
    static constexpr bool consuming_is_nothrow() { return noexcept(PreparedUnary(std::declval<PlanningOwnerAccess &>(), std::declval<GCArgs &&>())); }
    std::string node_name() const override { return "PreparedUnary"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Node &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { return make_node<PreparedUnary>(std::move(children)); }
};
static_assert(PreparedUnary::consuming_is_nothrow());

Ptr number(int value) { return make_node<Number>(value); }
Ptr pair(Ptr a, Ptr b, std::string name = "Add") { return make_node<Pair>(std::move(a), std::move(b), std::move(name)); }
auto as_number(const Ptr &node) { return CurrentAccess::get().cast<const Number>(node); }
int value(const Ptr &node) { return as_number(node)->value(); }
std::optional<Ptr> replace_one(const Ptr &node) {
    if (auto n = as_number(node); n && n->value() == 1) return number(9);
    return {};
}
// No callback is retained in a planning object. Modes exercise actual virtual
// dispatch through the public tree API, not a standalone duplicate renderer.
class RenderProbe final : public Node {
    using Members = std::vector<cppgc::Member<const Node>>;
    struct GCArgs { PreparedOrigin origin; std::tuple<Members, int32_t> fields; };
    friend struct lemo::catalyst::NodeFactory<RenderProbe>;
    static GCArgs prepare(PlanningOwnerAccess &access, Children children, int32_t mode = 0) {
        auto origin = capture_origin();
        Members members;
        for (const auto &child : children) {
            if (!child) throw std::invalid_argument("null render probe child");
            members.push_back(access.member(child));
        }
        if (mode == 1 && children.size() != 1) throw std::invalid_argument("render adapter needs one child");
        return {std::move(origin), std::make_tuple(std::move(members), mode)};
    }
public:
    RenderProbe(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Node(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    using Node::tree_string;
    using Node::generate_tree_string;
    PlanningChildrenView<const Node> children() const override { return member_view(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { Node::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "Probe"; }
    std::string arg_string(int32_t fields) const override { return std::to_string(fields); }
    std::string verbose_string(int32_t fields) const override { return "Verbose " + std::to_string(fields); }
    std::string verbose_string_with_suffix(int32_t fields) const override { return "Suffix " + std::to_string(fields); }
    std::string simple_string_with_node_id() const override { return "Probe (id)"; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void tree_string(TreeStringAppend append, bool verbose, bool suffix, int32_t fields, bool print_id) const override {
        if (fields_.get<1>() == 2) { append("callback override\n"); return; }
        Node::tree_string(append, verbose, suffix, fields, print_id);
    }
    void generate_tree_string(int32_t depth, LastChildren last, TreeStringAppend append,
            bool verbose, std::string prefix, bool suffix, int32_t fields,
            bool print_id, int32_t indent = 0) const override {
        if (fields_.get<1>() == 1) {
            children()[0]->generate_tree_string(depth, last, append, verbose, "", false, fields, print_id, indent);
            return;
        }
        Node::generate_tree_string(depth, last, append, verbose, prefix, suffix, fields, print_id, indent);
    }
protected:
    bool same_parameters(const Node &other) const override { return fields_.get<1>() == static_cast<const RenderProbe &>(other).fields_.get<1>(); }
    size_t parameter_hash() const override { return std::hash<int32_t>{}(fields_.get<1>()); }
    Ptr copy_with_children(Children children) const override { return make_node<RenderProbe>(std::move(children), fields_.get<1>()); }
private:
    PlanningFields<Members, int32_t> fields_;
};

void rendering_contracts() {
    using Append = AnyTreeNode::TreeStringAppend;
    using Last = AnyTreeNode::LastChildren;
    using Generate = void (AnyTreeNode::*)(int32_t, Last, Append, bool,
        std::string, bool, int32_t, bool, int32_t) const;
    static_assert(std::is_same_v<decltype(static_cast<Generate>(&AnyTreeNode::generate_tree_string)), Generate>);
    auto list = std::make_shared<TreeStringLastChildren>();
    auto plain = pair(number(1), number(2));
    std::vector<std::string> parts;
    Append append = [&](const std::string &part) { parts.push_back(part); };
    auto joined = [&] { std::string text; for (const auto &part : parts) text += part; return text; };
    plain->generate_tree_string(0, list, append, false, "* ", false, -1, false, 1);
    check(joined() == "   * Add\n   :- * Number 1\n   +- * Number 2\n" && list->size() == 0,
        "source indent precedes tree branches and regular children inherit prefix");
    check(parts.size()>=4 && parts[0] == "   " && parts[1] == "* " && parts[2] == "Add" && parts[3] == "\n",
        "prefix, text and newline are distinct append calls");
    std::string supplied_prefix = "old ";
    std::string prefix_output;
    Append replace_prefix = [&](const std::string &part) { prefix_output += part; supplied_prefix = "new "; };
    number(1)->generate_tree_string(0, list, replace_prefix, false, supplied_prefix, false, 1, false, 1);
    check(prefix_output == "   old Number 1\n", "immutable source prefix is snapshotted before callbacks run");
    std::string stable_output;
    Append rebound;
    rebound = [&](const std::string &part) {
        stable_output += part;
        rebound = [](const std::string &) { throw std::runtime_error("rebound callable ran"); };
    };
    number(1)->generate_tree_string(0, list, rebound, false, "* ", false, 1, false);
    check(stable_output == "* Number 1\n", "source callback handle survives caller variable rebinding between fragments");
    auto nested = make_node<OptionalNode>(Children{number(1)}, number(2));
    parts.clear();
    nested->generate_tree_string(0, list, append, false, "* ", false, 0, false, -1);
    check(joined() == "* Optional\n:  +- Number 2\n+- * Number 1\n" && list->size() == 0,
        "inner children use empty prefix and depth+2, negative indent emits nothing");
    auto probe = make_node<RenderProbe>(Children{});
    AnyTreeNode::AnyPtr base = probe;
    check(base->tree_string(false, false, INT32_MIN) == "Probe -2147483648\n",
        "signed maxFields reaches concrete formatter unchanged");
    check(base->tree_string(true, true, 0) == "Suffix 0\n" &&
        base->tree_string(false, true, 7, true) == "Probe (id)\n" &&
        base->tree_string(true, false, INT32_MAX) == "Verbose 2147483647\n",
        "source verbose, suffix, printId precedence and full signed domain");
    auto conf = lemo::sql::internal::SQLConf::create_native_safe();
    conf->set_conf_string("spark.sql.debug.maxToStringFields", "3");
    lemo::sql::internal::SQLConf::with_existing_conf(conf, [&] {
        check(base->tree_string(false) == "Probe 3\n", "default maxFields reads active SQLConf");
        conf->set_conf_string("spark.sql.debug.maxToStringFields", "9");
        check(base->tree_string(false) == "Probe 9\n", "default maxFields is read at each call");
        conf->set_conf_string("spark.sql.maxPlanStringLength", "0");
        check(base->tree_string(false) == "Truncated plan of 8 characters",
            "source SQLConf maximum plan length feeds the default bounded sink");
        conf->set_conf_string("spark.sql.maxPlanStringLength", "1k");
        check(conf->max_plan_string_length() == 1024 && base->tree_string(false) == "Probe 9\n",
            "source byte-unit configuration is accepted by the plan string bound");
        rejects([&] { conf->set_conf_string("spark.sql.maxPlanStringLength", "-1"); }, "Invalid value");
        rejects([&] { conf->set_conf_string("spark.sql.maxPlanStringLength", "2147483633"); }, "Invalid value");
    });
    auto callback = make_node<RenderProbe>(Children{}, 2);
    AnyTreeNode::AnyPtr callback_base = callback;
    check(callback_base->tree_string() == "callback override\n", "string facade calls virtual callback overload");
    auto discard = [](const std::string &) {};
    base->tree_string(discard, false, false, -1, false);
    base->tree_string([](const std::string &) {}, false, false, -1, false);
    struct MutableAppender {
        int calls = 0;
        void operator()(const std::string &) { ++calls; }
    } mutable_append;
    base->tree_string(mutable_append, false, false, 1, false);
    check(mutable_append.calls == 3, "callable overload borrows original mutable functor without copying it");
    auto adapter = make_node<RenderProbe>(Children{probe}, 1);
    AnyTreeNode::AnyPtr adapter_base = adapter;
    parts.clear();
    adapter_base->generate_tree_string(0, list, append, true, "discard", true, -7, false, 0);
    check(joined() == "Verbose -7\n", "generate override delegates at same depth and resets prefix/suffix");
    check(base->tree_string(false, false, 5, false, 0) == "Truncated plan of 8 characters",
        "zero-length sink counts actual virtual rendering without keeping the output");
    parts.clear();
    probe->generate_tree_string(0, {}, append, false, "", false, 2, false);
    check(joined() == "Probe 2\n", "null list is untouched for a depth-zero leaf");
    rejects([&] { probe->generate_tree_string(1, {}, append, false, "", false, 2, false); }, "null tree rendering list");
    rejects([&] { probe->generate_tree_string(1, list, append, false, "", false, 2, false); }, "tree rendering list index");
    list->add(std::nullopt);
    bool null_boolean = false;
    try { probe->generate_tree_string(1, list, append, false, "", false, 2, false); }
    catch (const std::bad_optional_access &) { null_boolean = true; }
    check(null_boolean && list->size() == 1, "null boxed Boolean fails only on unboxing");
    list->remove(0);
    Append fail_child = [&](const std::string &part) { if (part == "Number 1") throw std::runtime_error("append failure"); };
    rejects([&] { plain->generate_tree_string(0, list, fail_child, false, "", false, 2, false); }, "append failure");
    check(list->size() == 1 && list->get(0) == false, "source callback failure leaves current child marker in caller list");
    list->remove(0);
    auto siblings = make_node<RenderProbe>(Children{number(1), number(2), number(3)});
    std::string observed;
    Append mutate = [&](const std::string &part) {
        observed += part;
        if (part == "Number 1") list->set(0, true);
    };
    siblings->generate_tree_string(0, list, mutate, false, "", false, 1, false);
    check(observed == "Probe 1\n:- Number 1\n+- Number 2\n+- Number 3\n" && list->size() == 0,
        "source init siblings share the same mutable ancestor marker");
    list->add(false); list->add(false); list->add(true);
    Append modify_structure = [&](const std::string &) { list->add(false); };
    rejects([&] { probe->generate_tree_string(1, list, modify_structure, false, "", false, 1, false); },
        "concurrent tree rendering list modification");
    while (list->size()) list->remove(list->size() - 1);
    list->add(true);
    parts.clear();
    auto overflow_parent = make_node<RenderProbe>(Children{number(1)});
    overflow_parent->generate_tree_string(INT32_MAX, list, append, false, "", false, 1, false);
    check(joined() == "+- Probe 1\nNumber 1\n" && list->size() == 1 && list->get(0) == true,
        "source depth+1 wraps to Int.MinValue and preserves the initial list");
    check(diagnostic_field_count(INT32_MIN) == 0 && diagnostic_field_count(INT32_MAX) == size_t(INT32_MAX) &&
        diagnostic_fields_truncated(0, -1) && !diagnostic_fields_truncated(0, 0),
        "signed source truncation predicate remains distinct from nonnegative Seq.take count");
}

void prepared_base_contracts() {
    const auto child = number(7);
    const auto before = PreparedUnary::constructed;
    rejects([&] { make_node<PreparedUnary>(Children{}); }, "Incorrect number of children");
    rejects([&] { make_node<PreparedUnary>(Children{Ptr{}}); }, "null Catalyst child");
    check(PreparedUnary::constructed == before, "arity/null preparation failure must precede node construction");
    Origin original;
    original.line = 12;
    original.start_position = 9;
    original.object_type = std::u16string(1024, u't');
    original.object_name = std::u16string(1024, u'n');
    original.foreign_error_context = std::make_pair(std::u16string(1024, u'a'), std::u16string(1024, u'b'));
    Origin replacement;
    replacement.line = 99;
    replacement.object_name = u"replacement";
    const auto prepared = CurrentOrigin::with_origin(original, [&] {
        auto result = make_node<PreparedUnary>(Children{child}, replacement);
        check(CurrentOrigin::get().line == 99, "fixture changes CurrentOrigin between preparation and consumption");
        return result;
    });
    check(prepared->origin().line == original.line && prepared->origin().start_position == original.start_position &&
        prepared->origin().object_type == original.object_type && prepared->origin().object_name == original.object_name &&
        prepared->origin().foreign_error_context == original.foreign_error_context,
        "prepared Origin owns copied optional UTF-16 fields rather than rereading current context");
    check(prepared->child() == child && PreparedUnary::constructed == before + 1,
        "prepared children preserve the actual managed object identity");
    TreeNodeTag<std::string> tag{"prepared-base"};
    prepared->set_tag_value(tag, std::string("kept"));
    const auto cloned = prepared->clone();
    check(cloned != prepared && cloned->children()[0] != child && cloned->fast_equals(*prepared) &&
        cloned->origin().object_name == original.object_name && cloned->get_tag_value(tag) == "kept",
        "prepared construction preserves ordinary deep clone, Origin and tag contracts");
    // A preparation that later fails still captures Origin first, without
    // entering any consuming constructor or changing the existing error text.
    CurrentOrigin::with_origin(original, [&] {
        rejects([&] { make_node<PreparedUnary>(Children{}, replacement); }, "Incorrect number of children");
        check(CurrentOrigin::get().line == 99, "Origin capture precedes fixed-arity validation");
    });
}

void structural_contracts() {
    auto original = pair(number(1), pair(number(2), number(3), "Multiply"));
    check(original->height() == 3 && original->collect_leaves().size() == 3, "height/leaves");
    check(original->tree_pattern_bits().contains_all_patterns({TreePattern::LITERAL, TreePattern::BINARY_ARITHMETIC}), "subtree patterns");
    check(original->tree_pattern_bits().contains_all_patterns({}) && !original->tree_pattern_bits().contains_any_pattern({}), "empty pattern predicates");
    std::vector<std::string> down, up;
    const auto label = [](const Ptr &node) { return node->simple_string(); };
    auto unchanged = original->transform_down([&](const Ptr &node) -> std::optional<Ptr> { down.push_back(label(node)); return {}; });
    original->transform_up([&](const Ptr &node) -> std::optional<Ptr> { up.push_back(label(node)); return {}; });
    check(down == std::vector<std::string>{"Add", "Number 1", "Multiply", "Number 2", "Number 3"}, "preorder transform");
    check(up == std::vector<std::string>{"Number 1", "Number 2", "Number 3", "Multiply", "Add"}, "postorder transform");
    check(unchanged == original, "no-op transform must preserve identity");
    auto equals = original->transform_down([](const Ptr &node) -> std::optional<Ptr> { return node->clone(); });
    check(equals == original, "structurally equal preorder replacement must preserve identity");
    auto changed = original->transform(replace_one);
    check(value(changed->children()[0]) == 9 && changed->children()[1] == original->children()[1], "untouched sibling sharing");
    const auto cloned = original->clone();
    check(cloned != original && cloned->fast_equals(*original) && cloned->hash_code() == original->hash_code(), "clone equality/hash");
    check(original->with_new_children({number(1), pair(number(2), number(3), "Multiply")}) == original,
        "equal replacement children must preserve parent identity");
    auto changed_right = original->with_new_children({original->children()[0], pair(number(2), number(4), "Multiply")});
    check(!original->fast_equals(*changed_right) && changed_right->children()[0] == original->children()[0] &&
        value(changed_right->children()[1]->children()[1]) == 4, "late child mismatch must rebuild the parent");
    auto old_nodes = original->map([](const Ptr &node) { return node; });
    auto new_nodes = cloned->map([](const Ptr &node) { return node; });
    check(old_nodes.size()==5 && new_nodes.size()==old_nodes.size(),"deep clone must preserve the complete five-node traversal");
    for (size_t i = 0; i < old_nodes.size(); ++i) check(old_nodes[i] != new_nodes[i], "deep clone must copy each child occurrence");
    const auto collected = original->collect<int>([](const Ptr &node) -> std::optional<int> {
        if (auto n = as_number(node)) return n->value(); return {};
    });
    check(collected == std::vector<int>{1, 2, 3}, "collect order");
    check(value(original->find([](const Ptr &node) { return node->node_name() == "Number"; })) == 1, "find first");
    check(!original->exists([](const Ptr &node) { return node->node_name() == "Missing"; }), "exists negative");
    check(original->collect_first<int>([](const Ptr &node) -> std::optional<int> {
        if (auto n = as_number(node)) return n->value(); return {};
    }) == 1, "collectFirst order");
    std::vector<std::string> walked;
    original->foreach_up([&](const Ptr &node) { walked.push_back(label(node)); });
    check(walked == up, "foreachUp order");
    check(original->flat_map([](const Ptr &) { return std::vector<int>{1, 2}; }).size() == 10, "flatMap");
    rejects([&] { original->with_new_children({number(1)}); }, "Incorrect number");
    rejects([&] { original->map_children([](const Ptr &) -> Ptr { return {}; }); }, "null node");
    rejects([&] { original->transform([](const Ptr &) -> std::optional<Ptr> { return Ptr{}; }); }, "null node");
    auto optional = make_node<OptionalNode>(Children{number(1)}, number(77));
    const auto copied = CurrentAccess::get().cast<const OptionalNode>(optional->clone());
    check(copied->non_child() == optional->non_child() && copied->children()[0] != optional->children()[0], "non-child clone sharing");
    check(value(optional->transform(replace_one)->children()[0]) == 9, "optional child transform");
    const auto empty = make_node<OptionalNode>();
    check(empty->transform(replace_one) == empty && empty->make_copy({number(1)})->children().size() == 1, "optional constructor copy");
    auto child = original->children()[0];
    auto remapped = original->map_children([&](const Ptr &node) { return node == child ? node->clone() : number(4); });
    check(remapped->children()[0] == child, "binary mapChildren must preserve equal sibling identity");
    for (size_t count : {3U, 4U}) {
        Children children(count, child);
        Ptr fixed = count == 3 ? Ptr(make_node<FixedNode<3>>(children)) : Ptr(make_node<FixedNode<4>>(children));
        check(fixed->map_children([](const Ptr &node) { return node->clone(); }) == fixed, "arity no-op map");
        check(fixed->clone() != fixed && fixed->clone()->fast_equals(*fixed), "arity clone");
    }
    check(original->node_numbered(2) == original->children()[1] && !original->node_numbered(-1) && !original->node_numbered(99), "tree numbering");
    check(optional->node_numbered(1) == optional->non_child() && optional->node_numbered(2) == optional->children()[0], "inner numbering order");
    check(original->as_code() == "Add(Number(1),Multiply(Number(2),Number(3)))", "code rendering");
    check(AnyTreeNode::quote_json("quote\" slash\\ newline\n tab\t\x01") ==
        "\"quote\\\" slash\\\\ newline\\u000a tab\\u0009\\u0001\"", "JSON escaping");
    check(original->to_json().find("\"left\":0") != std::string::npos && original->pretty_json().find('\n') != std::string::npos, "JSON fields/pretty");
    check(original->tree_string().find(":- Number 1") != std::string::npos && original->numbered_tree_string().find("00 Add") == 0, "tree rendering");
    check(original->tree_string(true, false, 25, false, 0) == "Truncated plan of " + std::to_string(original->tree_string().size()) + " characters", "bounded diagnostic rendering");
    check(TreeNodeRef{original} == TreeNodeRef{original} && !(TreeNodeRef{original} == TreeNodeRef{cloned}), "TreeNodeRef identity");
}
void fixed_arity_map_fast_paths() {
    auto leaf = number(1);
    unsigned calls = 0;
    check(leaf->map_children([&](const Ptr &child) { ++calls; return child; }) == leaf && calls == 0,
          "Spark LeafLike returns self without invoking the child callback");
    auto unary = make_node<PreparedUnary>(Children{leaf});
    const auto before = PreparedUnary::constructed;
    auto equal_unary = unary->map_children([](const Ptr &) { return number(1); });
    check(equal_unary == unary && PreparedUnary::constructed == before,
          "Spark UnaryLike preserves its original node for an equal child");
    Origin origin;origin.line = 17;
    auto binary = CurrentOrigin::with_origin(origin, [&] { return pair(leaf, number(2)); });
    std::vector<int> order;
    auto changed = binary->map_children([&](const Ptr &child) {
        order.push_back(value(child));return number(value(child) == 1 ? 1 : 3);
    });
    check(order == std::vector<int>({1,2}), "binary mapping invokes left before right");
    check(changed != binary && changed->children()[0] == leaf && value(changed->children()[1]) == 3,
          "Spark BinaryLike preserves the original equal left child when the right child changes");
    check(changed->origin().line == 17, "changed fixed-arity copies retain their original Origin");
    rejects([&] { binary->map_children([](const Ptr &) { return Ptr{}; }); }, "null node");
}
void metadata_and_pruning() {
    TreeNodeTag<std::string> tag{"test"};
    TreeNodeTag<std::monostate> marker{"metadata-marker"};
    Origin source;
    source.line = 1; source.start_position = 7;
    auto root = CurrentOrigin::with_origin(source, [] { return pair(number(1), number(2)); });
    root->set_tag_value(marker, std::monostate{});
    check(root->get_tag_value(marker).has_value(), "monostate metadata marker remains present");
    root->unset_tag_value(marker);
    root->set_tag_value(tag, std::string("parent"));
    root->children()[0]->set_tag_value(tag, std::string("child"));
    auto cloned = root->clone();
    auto down = root->transform_down(replace_one), up = root->transform_up(replace_one);
    for (const auto &node : {cloned, down, up}) {
        check(node->origin().line == 1 && node->children()[0]->origin().start_position == 7, "origin must follow copy/transform");
        check(node->get_tag_value(tag) == "parent" && node->children()[0]->get_tag_value(tag) == "child", "tags must follow copy/transform");
    }
    auto other = number(5);
    TreeNodeTag<int> another{"another"};
    other->set_tag_value(another, 10);
    other->copy_tags_from(*root);
    check(!other->get_tag_value(tag) && other->get_tag_value(another) == 10, "copyTagsFrom cannot merge into nonempty target");
    other->unset_tag_value(another); other->copy_tags_from(*root);
    check(other->get_tag_value(tag) == "parent", "copy into empty tags");
    int calls = 0;
    auto pure = [&](const Ptr &) -> std::optional<Ptr> { ++calls; return {}; };
    const auto process = [](const TreePatternBits &) { return true; };
    root->transform_down_with_pruning(process, RuleId(0), pure);
    const auto first_calls = calls;
    root->transform_down_with_pruning(process, RuleId(0), pure);
    check(first_calls == 3 && calls == first_calls, "ineffective known rule was re-run");
    root->transform_down(pure); root->transform_down(pure);
    check(calls == first_calls + 6, "unknown rule must not be cached");
    calls = 0;
    check(root->transform_up_with_pruning(process, RuleId(1), pure) == root && calls == 3,
        "postorder no-op must preserve identity");
    root->transform_up_with_pruning(process, RuleId(1), pure);
    check(calls == 3, "postorder known rule must be cached");
    calls = 0;
    root->transform_up_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::JOIN); }, unknown_rule_id, pure);
    check(calls == 0, "pattern predicate did not prune whole subtree");
    auto before_after = root->transform_up_with_before_and_after_rule_on_children([](const Ptr &) { return true; }, unknown_rule_id,
        [](const Ptr &before, const Ptr &after) -> std::optional<Ptr> {
            if (auto n = as_number(before); n && n->value() == 1) return number(8);
            if (before->node_name() == "Add") check(value(after->children()[0]) == 8, "before/after did not expose rewritten children");
            return {};
        });
    check(value(before_after->children()[0]) == 8 && before_after->get_tag_value(tag) == "parent", "before/after result tags");
    CurrentOrigin::reset();
    rejects([&] { CurrentOrigin::with_origin(source, [] { throw std::runtime_error("origin failure"); }); }, "origin failure");
    check(!CurrentOrigin::get().line, "CurrentOrigin was not restored on exception");
    bool isolated = false;
    std::thread thread([&] { isolated = !CurrentOrigin::get().line; CurrentOrigin::set_position(9, 9); });
    thread.join();
    check(isolated && !CurrentOrigin::get().line, "CurrentOrigin leaked across threads");
    Origin context;
    context.sql_text = std::make_shared<const std::u16string>(u"select 1 / 0");
    context.start_index = 7; context.stop_index = 11;
    check(context.sql_fragment() == u"1 / 0" && context.sql_summary() == u"== SQL ==\nselect 1 / 0\n       ^^^^^\n", "SQL context fragment/summary");
    check(context.context()->context_type() == QueryContextType::SQL && context.get_query_context().size() == 1,
        "SQL query context type/filter");
    rejects([&] { context.context()->call_site(); }, "does not support");
    context.stop_index = 12; check(context.sql_fragment().empty() && context.sql_summary().empty(), "invalid SQL context");
    check(context.get_query_context().empty(), "invalid SQL context must be filtered");
    context.sql_text = std::make_shared<const std::u16string>(u"select \U0001f600");
    context.start_index = 7; context.stop_index = 8;
    check(context.sql_fragment() == u"\U0001f600", "Origin lost UTF-16 code-unit positions");
    Origin frame;
    frame.stack_trace = std::make_shared<const std::vector<StackTraceElement>>(
        std::vector<StackTraceElement>{{u"$divide", u"API.divide"}, {u"main", u"User.main(User.cpp:12)"}});
    auto diagnostic = frame.context();
    check(diagnostic->context_type() == QueryContextType::DataFrame && diagnostic->fragment() == u"divide" &&
        diagnostic->summary() == u"== DataFrame ==\n\"divide\" was called from\nUser.main(User.cpp:12)\n",
        "DataFrame query context formatting");
    rejects([&] { diagnostic->start_index(); }, "does not support");
    frame.foreign_error_context = std::make_pair(std::u16string(u"div"), std::u16string(u"Foreign.call"));
    check(frame.context()->fragment() == u"div" && frame.context()->call_site() == u"Foreign.call" &&
        frame.get_query_context().size() == 1, "foreign context override");
    check(RuleIdCollection().size() == 134 && RuleIdCollection(true).size() == 154, "fixed rule-id registry");
    check(RuleIdCollection().get_rule_id("org.apache.spark.sql.catalyst.optimizer.ConstantFolding").known(), "fixed rule name missing");
    rejects([] { RuleIdCollection().get_rule_id("missing"); }, "not registered");
    rejects([] { (void)RuleId(192); }, "invalid"); rejects([] { (void)RuleId(-2); }, "invalid");
}
using Sequence = PlanningSequence<Ptr>;
using MultiRule = Node::MultiRule;
class SynchronizedCache final : public lemo::execution::PlanningHeapObject {
public:
    explicit SynchronizedCache(PlanningOwnerAccess &access) noexcept
        : PlanningHeapObject(access), fields_(std::tuple<cppgc::Member<Sequence::State>>{}) {}
    std::optional<Sequence> get(PlanningOwnerAccess &access) const {
        const auto &stored = fields_.get<0>();
        return stored ? std::optional<Sequence>(Sequence(access.local(stored))) : std::optional<Sequence>{};
    }
    void set(PlanningOwnerAccess &access, const Sequence &sequence) { fields_.get<0>() = access.member(sequence.state()); }
    void clear() { fields_.get<0>() = nullptr; }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
private:
    PlanningFields<cppgc::Member<Sequence::State>> fields_;
};
class SynchronizedSource final : public lemo::execution::PlanningHeapObject {
public:
    SynchronizedSource(PlanningOwnerAccess &access, cppgc::Member<SynchronizedCache> cache) noexcept
        : PlanningHeapObject(access), fields_(std::make_tuple(std::move(cache), size_t{0})) {}
    std::optional<Ptr> next(PlanningOwnerAccess &access) {
        auto cache = access.local(fields_.get<0>());
        auto &index = fields_.get<1>();
        if (index == 2) { cache->clear(); return {}; }
        auto next = number(static_cast<int>(++index));
        cache->set(access, Sequence::singleton(access, next));
        return next;
    }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
private:
    PlanningFields<cppgc::Member<SynchronizedCache>, size_t> fields_;
};
void lazy_contracts() {
    auto access = CurrentAccess::get();
    auto original = pair(pair(number(1), number(2)), pair(number(3), number(4)));
    auto rule = MultiRule::make(access, std::tuple<>{},
        [](PlanningOwnerAccess &owner, const std::tuple<> &, const Ptr &node) -> std::optional<Sequence> {
            if (auto n = as_number(node)) {
                if (n->value() == 1) return Sequence::from_values(owner, {number(10), number(11), number(12)});
                if (n->value() == 2) return Sequence::from_values(owner, {number(20), number(21)});
            }
            if (node->children().size() == 2 && as_number(node->children()[0]) && value(node->children()[0]) == 3)
                return Sequence::from_values(owner, {number(30), number(31)});
            return {};
        });
    auto alternatives = original->multi_transform_down(rule).take(100);
    check(alternatives.size() == 12, "lazy Cartesian cardinality");
    size_t index = 0;
    for (int right : {30, 31}) for (int b : {20, 21}) for (int a : {10, 11, 12}) {
        auto expected = pair(pair(number(a), number(b)), number(right));
        check(alternatives[index++]->fast_equals(*expected), "lazy Cartesian order");
    }
    auto limited_rule = MultiRule::make(access, std::tuple<>{},
        [](PlanningOwnerAccess &owner, const std::tuple<> &, const Ptr &node) -> std::optional<Sequence> {
            auto n = as_number(node);
            if (n && n->value() == 1) return Sequence::from_values(owner, {number(10), number(11), number(12)});
            if (n && n->value() == 2) {
                return Sequence::from_producer(owner, std::tuple<>{},
                    [](PlanningOwnerAccess &, const std::tuple<> &, size_t &cursor) -> std::optional<Ptr> {
                        if (cursor++ == 0) return number(20);
                        // Exact std::runtime_error is the reviewed replayable
                        // native failure domain, unlike bad_alloc/unknown types.
                        throw std::runtime_error("lazy tail evaluated");
                    });
            }
            return {};
        });
    auto limited = pair(number(1), number(2))->multi_transform_down(limited_rule);
    check(limited.take(3).size() == 3, "take over-evaluated tail");
    rejects([&] { (void)limited.take(4); }, "lazy tail");
    check(limited.take(3).size() == 3, "memoized prefix lost after tail exception");
    auto pruned_rule = MultiRule::make(access, std::tuple<>{},
        [](PlanningOwnerAccess &owner, const std::tuple<> &, const Ptr &node) -> std::optional<Sequence> {
            if (auto n = as_number(node)) {
                if (n->value() == 1) {
                    return Sequence::from_producer(owner, std::tuple<>{},
                        [](PlanningOwnerAccess &, const std::tuple<> &, size_t &) -> std::optional<Ptr> {
                            throw std::runtime_error("head evaluated");
                        });
                }
                if (n->value() == 2) return Sequence::empty_sequence(owner);
            }
            return {};
        });
    auto pruned = pair(number(1), number(2))->multi_transform_down(pruned_rule);
    check(pruned.empty(), "empty tail must prune before evaluating head");
    auto cache = access.make_local<SynchronizedCache>();
    using CacheCapture = std::tuple<PlanningBorrow<SynchronizedCache>>;
    auto synchronized_rule = MultiRule::make(access, CacheCapture(cache),
        [](PlanningOwnerAccess &owner, const CacheCapture &data, const Ptr &node) -> std::optional<Sequence> {
            if (!as_number(node)) return {};
            const auto &shared = std::get<0>(data);
            if (auto cached = shared->get(owner)) return cached;
            auto source = owner.make_local<SynchronizedSource>(owner.member(shared));
            using SourceCapture = std::tuple<PlanningBorrow<SynchronizedSource>>;
            return Sequence::from_producer(owner, SourceCapture(source),
                [](PlanningOwnerAccess &access, const SourceCapture &captured, size_t &) -> std::optional<Ptr> {
                    return std::get<0>(captured)->next(access);
                });
        });
    auto synchronized = pair(number(1), number(2))->multi_transform_down(synchronized_rule).take(10);
    check(synchronized.size() == 2 && synchronized[0]->fast_equals(*pair(number(1), number(1))) &&
        synchronized[1]->fast_equals(*pair(number(2), number(2))), "non-Cartesian synchronized generators");
    auto retain_rule = MultiRule::make(access, std::tuple<>{},
        [](PlanningOwnerAccess &owner, const std::tuple<> &, const Ptr &node) -> std::optional<Sequence> {
            if (node->node_name() == "Add") return Sequence::from_values(owner, {number(100), node});
            return {};
        });
    auto retain = pair(number(1), number(2))->multi_transform_down(retain_rule).take(10);
    check(retain.size() == 2 && value(retain[0]) == 100 && retain[1]->node_name() == "Add", "non-leaf original alternative");
}
void deferred_capture_lifetimes() {
    lemo::execution::PlanningHeapHost host;
    using Captures = std::tuple<Ptr>;
    std::unique_ptr<Captures> expired_capture;
    auto sequence_root = host.export_root([&](PlanningOwnerAccess &access) {
        auto input = pair(number(1), number(2));
        expired_capture = std::make_unique<Captures>(input);
        auto rule = MultiRule::make(access, std::tuple<>{},
            [](PlanningOwnerAccess &owner, const std::tuple<> &, const Ptr &node) -> std::optional<Sequence> {
                if (auto n = as_number(node); n && n->value() == 1)
                    return Sequence::from_values(owner, {number(9), number(10)});
                return {};
            });
        auto sequence = input->multi_transform_down(rule);
        check(sequence.take(1).at(0)->fast_equals(*pair(number(9), number(2))), "first deferred tree result");
        return sequence.state();
    });
    host.collect();
    host.invoke([&](PlanningOwnerAccess &access) {
        Sequence sequence(access.borrow(sequence_root));
        auto replayed = sequence.take(2);
        check(replayed.size() == 2 && replayed[0]->fast_equals(*pair(number(9), number(2))) &&
            replayed[1]->fast_equals(*pair(number(10), number(2))),
            "rooted sequence retains actual tree/callback fields across collection and resumes in a new frame");
        rejects([&] {
            (void)MultiRule::make(access, *expired_capture,
                [](PlanningOwnerAccess &owner, const Captures &data, const Ptr &) -> std::optional<Sequence> {
                    return Sequence::singleton(owner, std::get<0>(data));
                });
        }, "live owner callback scope");
    });
    expired_capture.reset();
    sequence_root.reset();
    host.close();
}
static_assert(!LegacyDeferredValueAllowed<Ptr>::value);
static_assert(!LegacyDeferredValueAllowed<std::vector<Ptr>>::value);

void view_lifetime_contracts() {
    using View = PlanningChildrenView<const Node>;
    lemo::execution::PlanningHeapHost host;
    std::unique_ptr<View> escaped;
    std::unique_ptr<View::const_iterator> escaped_iterator;
    auto external = host.export_root([&](PlanningOwnerAccess &) {
        auto root = pair(number(10), number(11));
        check(std::all_of(root->children().begin(), root->children().end(), [](const Ptr &child) {
            return value(child) >= 10;
        }), "two temporary children views must supply matching iterator storage");
        Children copied(root->children().begin(), root->children().end());
        auto snapshot = root->children().to_vector();
        check(snapshot == copied, "checked explicit view snapshot preserves child identity/order");
        check(copied.size() == 2 && copied[0] == root->children()[0], "temporary view iterator range construction");
        auto iterator = [&] { auto temporary_view = root->children(); return temporary_view.begin(); }();
        check(value(*iterator) == 10, "iterator owns parent pin after temporary view destruction");
        ++iterator;
        check(value(*iterator) == 11 && ++iterator == root->children().end(), "iterator remains paired with a later view end");
        auto another = pair(number(12), number(13));
        rejects([&] { (void)(root->children().begin() == another->children().end()); }, "storage mismatch");
        auto view = root->children();
        auto moved = std::move(view);
        rejects([&] { (void)view.end(); }, "empty planning children view");
        auto first = moved.begin();
        auto live = std::move(first);
        rejects([&] { (void)*first; }, "empty planning child iterator");
        rejects([&] { (void)(live == first); }, "empty planning child iterator");
        check(value(*live) == 10 && moved[1] == copied[1], "moving a view and iterator retains their parent");
        EXPECT_THROW((void)*moved.end(), std::out_of_range);
        EXPECT_THROW((void)moved[2], std::out_of_range);
        escaped = std::make_unique<View>(root->children());
        escaped_iterator = std::make_unique<View::const_iterator>(root->children().begin());
        return root;
    });
    rejects([&] { (void)escaped->size(); }, "live owner callback scope");
    rejects([&] { (void)**escaped_iterator; }, "live owner callback scope");
    host.invoke([&](PlanningOwnerAccess &access) {
        auto current = access.borrow(external);
        check(current->children().size() == 2, "external root can be freshly borrowed in another frame");
        // Populate this frame's typed view index with the same parent and child.
        auto children = current->children();
        check(value(children[0]) == 10 && children[0] == *children.begin(),
              "new frame reads the same ordered children by index and iterator");
        rejects([&] { (void)(*escaped)[0]; }, "live owner callback scope");
        rejects([&] { (void)**escaped_iterator; }, "live owner callback scope");
        rejects([&] { (void)escaped->begin(); }, "live owner callback scope");
        rejects([&] { (void)(*escaped_iterator == current->children().end()); }, "live owner callback scope");
        rejects([&] { (void)(children.begin() == *escaped_iterator); }, "live owner callback scope");
        rejects([&] { (void)escaped->end(); }, "live owner callback scope");
    });
    external.reset();
    host.close(); // Expired native view/iterator copies must not block close.
    std::thread caller([view = std::move(escaped), iterator = std::move(escaped_iterator)]() mutable {
        view.reset(); iterator.reset();
    });
    caller.join();
}

void metadata_owner_boundaries() {
    lemo::execution::PlanningHeapHost host, foreign;
    const AnyTreeNode *raw_local = nullptr, *raw_foreign = nullptr;
    auto local = host.export_root([&](PlanningOwnerAccess &) {
        auto node = number(1);
        raw_local = &*node; // Test-only raw ingress: every metadata API must validate before reading fields.
        return node;
    });
    auto other = foreign.export_root([&](PlanningOwnerAccess &) {
        auto node = number(2); raw_foreign = &*node; return node;
    });
    TreeNodeTag<int> tag{"owner-checked"};
    rejects([&] { (void)raw_local->tags_empty(); }, "live owner callback scope");
    rejects([&] { raw_local->set_tag_value(tag, 1); }, "live owner callback scope");
    rejects([&] { (void)raw_local->get_tag_value(tag); }, "live owner callback scope");
    rejects([&] { raw_local->unset_tag_value(tag); }, "live owner callback scope");
    rejects([&] { raw_local->copy_tags_from(*raw_local); }, "live owner callback scope");
    host.invoke([&](PlanningOwnerAccess &access) {
        auto target = access.borrow(local);
        rejects([&] { target->copy_tags_from(*raw_foreign); }, "completed object from this owner heap");
        rejects([&] { raw_foreign->set_tag_value(tag, 1); }, "completed object from this owner heap");
        check(target->tags_empty(), "foreign metadata ingress must reject before any target mutation");
    });
    local.reset(); other.reset(); host.close(); foreign.close();
}
void typed_graph_tags_and_atomic_copy() {
    lemo::execution::PlanningHeapHost host;
    const auto before = Number::destroyed;
    TreeNodeTag<Ptr> graph_tag{"a_graph"};
    TreeNodeTag<Children> hidden_tag{"b_hidden_output"};
    TreeNodeTag<FailingCopyTagValue> failure_tag{"z_failure"};
    TreeNodeTag<int> existing_tag{"existing"};
    auto source = host.export_root([&](PlanningOwnerAccess &) {
        auto root = number(40);
        auto hidden = number(41);
        root->set_tag_value(graph_tag, hidden);
        root->set_tag_value(hidden_tag, Children{hidden});
        root->set_tag_value(failure_tag, FailingCopyTagValue{7});
        return root;
    });
    auto target = host.export_root([](PlanningOwnerAccess &) { return number(42); });
    auto nonempty = host.export_root([](PlanningOwnerAccess &) { return number(43); });
    host.collect();
    check(Number::destroyed == before, "typed scalar/vector graph tags trace hidden targets across collection");
    host.invoke([&](PlanningOwnerAccess &access) {
        auto from = access.borrow(source), into = access.borrow(target), occupied = access.borrow(nonempty);
        check(value(from->get_tag_value(graph_tag).value()) == 41 && from->get_tag_value(hidden_tag).value().size() == 1,
            "typed graph tag reads return frame-local values");
        occupied->set_tag_value(existing_tag, 1);
        occupied->copy_tags_from(*from);
        check(!occupied->get_tag_value(graph_tag) && occupied->get_tag_value(existing_tag) == 1,
            "any existing target tag forbids merging source graph tags");
        {
            struct RestoreTagFault {
                const bool previous=TagCodec<FailingCopyTagValue>::fail_copy;
                ~RestoreTagFault() { TagCodec<FailingCopyTagValue>::fail_copy=previous; }
            } fault;
            TagCodec<FailingCopyTagValue>::fail_copy = true;
            rejects([&] { into->copy_tags_from(*from); }, "injected tag clone failure");
        }
        check(into->tags_empty() && !into->get_tag_value(graph_tag), "failed later tag clone must not publish an earlier graph entry");
        into->copy_tags_from(*from);
        check(into->get_tag_value(graph_tag).value() == from->get_tag_value(graph_tag).value(), "tag copy preserves hidden object identity");
        into->set_tag_value(hidden_tag, Children{});
        check(into->get_tag_value(hidden_tag).has_value() && into->get_tag_value(hidden_tag).value().empty(),
            "present empty hidden output differs from absent tag");
    });
    source.reset();
    host.collect();
    check(Number::destroyed == before + 1, "copied graph tag retains hidden target after source root retires");
    host.invoke([&](PlanningOwnerAccess &access) {
        auto into = access.borrow(target);
        check(value(into->get_tag_value(graph_tag).value()) == 41, "copied tag survives collection independently of source");
        into->unset_tag_value(graph_tag);
    });
    host.collect();
    check(Number::destroyed == before + 2, "removing the final hidden edge releases its target");
    target.reset(); nonempty.reset(); host.close();
    check(Number::destroyed == before + 4, "last external roots release all actual tag test nodes");
}
void origin_owns_native_control_blocks() {
    lemo::execution::PlanningHeapHost host;
    using Root = lemo::execution::PlanningRoot<const Node>;
    std::weak_ptr<Root> external_envelope;
    const auto before = Number::destroyed;
    auto result = host.export_root([&](PlanningOwnerAccess &access) {
        auto hidden = number(81);
        auto holder = std::make_shared<Root>(access.export_root(hidden));
        external_envelope = holder;
        Origin input;
        input.sql_text = std::shared_ptr<const std::u16string>(new std::u16string(u"select 82"),
            [holder](const std::u16string *text) { delete text; });
        input.stack_trace = std::shared_ptr<const std::vector<StackTraceElement>>(
            new std::vector<StackTraceElement>{{u"method", u"description"}},
            [holder](const std::vector<StackTraceElement> *trace) { delete trace; });
        return CurrentOrigin::with_origin(input, [] { return number(82); });
    });
    check(external_envelope.expired(), "managed Origin must not retain caller control-block deleter roots");
    host.collect();
    check(Number::destroyed == before + 1, "detached native Origin does not keep its hidden graph root");
    host.invoke([&](PlanningOwnerAccess &access) {
        const auto origin = access.borrow(result)->origin();
        check(origin.sql_text && *origin.sql_text == u"select 82" && origin.stack_trace &&
            origin.stack_trace->at(0).method_name == u"method", "normalization preserves Origin content");
    });
    result.reset(); host.close();
    check(Number::destroyed == before + 2, "Origin test releases all managed nodes");
}

} // namespace

TEST(CatalystTrees, PreparedBaseContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { prepared_base_contracts(); });
    host.close();
}

TEST(CatalystTrees, RenderingContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { rendering_contracts(); });
    host.close();
}

TEST(CatalystTrees, StructuralContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { structural_contracts(); });
    host.close();
}

TEST(CatalystTrees, FixedArityMapFastPaths) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { fixed_arity_map_fast_paths(); });
    host.close();
}

TEST(CatalystTrees, MetadataAndPruning) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { metadata_and_pruning(); });
    host.close();
}

TEST(CatalystTrees, LazyContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { lazy_contracts(); });
    host.close();
}

TEST(CatalystTrees, DeferredCaptureLifetimes) {
    deferred_capture_lifetimes();
}

TEST(CatalystTrees, ViewLifetimeContracts) {
    view_lifetime_contracts();
}

TEST(CatalystTrees, MetadataOwnerBoundaries) {
    metadata_owner_boundaries();
}

TEST(CatalystTrees, TypedGraphTagsAndAtomicCopy) {
    typed_graph_tags_and_atomic_copy();
}

TEST(CatalystTrees, OriginOwnsNativeControlBlocks) {
    origin_owns_native_control_blocks();
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
