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
namespace lemo::catalyst {
namespace {
template<class Sequence> std::string window_list(const Sequence &expressions, bool code) {
    std::string text = "[";
    for (const auto &expression : expressions) { if (text.size() > 1) text += ','; text += code ? expression->as_code() : expression->to_json(); }
    return text + ']';
}
std::string window_hint_code(PlanningBorrow<const WindowHint> hint) {
    if (!hint) return "null";
    return AnyTreeNode::quote_json("WindowHint@" + std::to_string(CurrentAccess::get().identity_hash(hint)));
}
}

Window::GCArgs Window::prepare(PlanningOwnerAccess &access,WindowExpressions windows,Expressions partitions,SortOrder::Ordering orders,Ptr child,PlanningBorrow<const WindowHint> hint) {
    Children raw_children{std::move(child)};auto origin=capture_origin();auto children=UnaryLike<LogicalPlan>::prepare_children(access,std::move(raw_children));
    for(const auto &e:windows)if(!e)throw std::invalid_argument("null Window named expression");
    for(const auto &e:partitions)if(!e)throw std::invalid_argument("null Window partition expression");
    for(const auto &e:orders)if(!e)throw std::invalid_argument("null Window sort order");
    StoredWindows w;w.reserve(windows.size());for(const auto &e:windows)w.push_back(access.member(e));
    StoredPartitions p;p.reserve(partitions.size());for(const auto &e:partitions)p.push_back(access.member(e));
    StoredOrders o;o.reserve(orders.size());for(const auto &e:orders)o.push_back(access.member(e));
    return {std::move(origin),std::move(children),{std::move(w),std::move(p),std::move(o),access.member(hint)}};
}
Window::Window(PlanningOwnerAccess &access,GCArgs &&args) noexcept:UnaryNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
LogicalPlan::Attributes Window::output() const {
    auto result = child()->output();
    for (const auto &e : window_expressions()) result.push_back(e->to_attribute());
    return result;
}
AttributeSet Window::window_output_set() const {
    Expressions output;
    for (const auto &e : window_expressions()) output.push_back(e->to_attribute());
    return AttributeSet::from_expressions(output);
}
LogicalPlan::Expressions Window::expression_arguments() const {
    const auto windows=window_expressions();const auto partitions=partition_spec();const auto orders=order_spec();
    Expressions result(windows.begin(),windows.end());result.insert(result.end(),partitions.begin(),partitions.end());result.insert(result.end(),orders.begin(),orders.end());return result;
}
LogicalPlan::Ptr Window::copy_with_expressions(Expressions expressions) const {
    auto access=CurrentAccess::get();
    if (expressions.size() != fields_.get<0>().size() + fields_.get<1>().size() + fields_.get<2>().size())
        throw std::invalid_argument("Window expression field arity");
    size_t index = 0;
    WindowExpressions windows;
    for (size_t i = 0; i < fields_.get<0>().size(); ++i) {
        auto named = access.cast<const NamedExpression>(expressions[index++]);
        if (!named) throw std::invalid_argument("Window requires NamedExpression outputs");
        windows.push_back(std::move(named));
    }
    Expressions partitions;
    for (size_t i = 0; i < fields_.get<1>().size(); ++i) partitions.push_back(expressions[index++]);
    SortOrder::Ordering orders;
    for (size_t i = 0; i < fields_.get<2>().size(); ++i) {
        auto order = access.cast<const SortOrder>(expressions[index++]);
        if (!order) throw std::invalid_argument("Window requires SortOrder entries");
        orders.push_back(std::move(order));
    }
    return NodeFactory<Window>::make(access, std::move(windows), std::move(partitions), std::move(orders), child(), hint());
}
bool Window::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const Window &>(plan);auto access=CurrentAccess::get();
    if (!access.same_identity(hint(),other.hint()) || fields_.get<0>().size() != other.fields_.get<0>().size() || fields_.get<1>().size() != other.fields_.get<1>().size() ||
        fields_.get<2>().size() != other.fields_.get<2>().size()) return false;
    const auto left = expression_arguments(), right = other.expression_arguments();
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
size_t Window::parameter_hash() const {
    auto access=CurrentAccess::get();size_t hash=access.identity_hash(hint());
    auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
    add(fields_.get<0>().size()); add(fields_.get<1>().size()); add(fields_.get<2>().size());
    for (const auto &e : expression_arguments()) add(e->hash_code());
    return hash;
}
std::string Window::arg_string(int32_t fields) const {
    auto list = [&](const auto &expressions) {
        std::string text = "[";
        for (size_t i = 0; i < expressions.size() && i < lemo::catalyst::diagnostic_field_count(fields); ++i) {
            if (i) text += ','; text += expressions[i]->simple_string(fields);
        }
        if (expressions.size() > lemo::catalyst::diagnostic_field_count(fields)) text += "...";
        return text + ']';
    };
    return list(window_expressions()) + ',' + list(partition_spec()) + ',' + list(order_spec());
}
std::string Window::code_arguments() const {
    return window_list(window_expressions(), true) + ',' + window_list(partition_spec(), true) + ',' + window_list(order_spec(), true) + ',' +
        child()->as_code() + ',' + window_hint_code(hint());
}
Window::JsonFields Window::json_fields() const {
    return {{"windowExpressions", window_list(window_expressions(), false)}, {"partitionSpec", window_list(partition_spec(), false)},
        {"orderSpec", window_list(order_spec(), false)}, {"child", child()->to_json()}, {"hint", window_hint_code(hint())}};
}
WindowGroupLimit::GCArgs WindowGroupLimit::prepare(PlanningOwnerAccess &access,Expressions partitions,SortOrder::Ordering orders,Expression::Ptr rank,int32_t limit,Ptr child) {
    Children raw_children{std::move(child)};auto origin=capture_origin();auto children=UnaryLike<LogicalPlan>::prepare_children(access,std::move(raw_children));
    if(orders.empty()||limit<=0)throw std::invalid_argument("WindowGroupLimit requires nonempty orderSpec and positive limit");
    if(!rank)throw std::invalid_argument("null WindowGroupLimit rankLikeFunction");
    for(const auto &e:partitions)if(!e)throw std::invalid_argument("null WindowGroupLimit partition expression");
    for(const auto &e:orders)if(!e)throw std::invalid_argument("null WindowGroupLimit sort order");
    StoredPartitions p;p.reserve(partitions.size());for(const auto &e:partitions)p.push_back(access.member(e));
    StoredOrders o;o.reserve(orders.size());for(const auto &e:orders)o.push_back(access.member(e));
    return {std::move(origin),std::move(children),{std::move(p),std::move(o),access.member(rank),limit}};
}
WindowGroupLimit::WindowGroupLimit(PlanningOwnerAccess &access,GCArgs &&args) noexcept:UnaryNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
LogicalPlan::Expressions WindowGroupLimit::expression_arguments() const {
    auto result=partition_spec();const auto orders=order_spec();result.insert(result.end(),orders.begin(),orders.end());
    result.push_back(rank_like_function());
    return result;
}
LogicalPlan::Ptr WindowGroupLimit::copy_with_expressions(Expressions expressions) const {
    auto access=CurrentAccess::get();
    if (expressions.size() != fields_.get<0>().size() + fields_.get<1>().size() + 1)
        throw std::invalid_argument("WindowGroupLimit expression field arity");
    Expressions partitions(expressions.begin(), expressions.begin() + fields_.get<0>().size());
    SortOrder::Ordering orders;
    for (size_t i = 0; i < fields_.get<1>().size(); ++i) {
        auto order = access.cast<const SortOrder>(expressions[fields_.get<0>().size()+i]);
        if (!order) throw std::invalid_argument("WindowGroupLimit requires SortOrder entries");
        orders.push_back(std::move(order));
    }
    return NodeFactory<WindowGroupLimit>::make(access, std::move(partitions), std::move(orders), expressions.back(), limit(), child());
}
bool WindowGroupLimit::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const WindowGroupLimit &>(plan);
    if (limit() != other.limit() || fields_.get<0>().size() != other.fields_.get<0>().size() || fields_.get<1>().size() != other.fields_.get<1>().size()) return false;
    const auto left = expression_arguments(), right = other.expression_arguments();
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
size_t WindowGroupLimit::parameter_hash() const {
    size_t hash = static_cast<size_t>(limit());
    hash = hash * 31 + fields_.get<0>().size(); hash = hash * 31 + fields_.get<1>().size();
    for (const auto &e : expression_arguments()) hash = hash * 31 + e->hash_code();
    return hash;
}
std::string WindowGroupLimit::arg_string(int32_t fields) const {
    std::string result;
    const auto expressions = expression_arguments();
    for (size_t i = 0; i < expressions.size() && i < lemo::catalyst::diagnostic_field_count(fields); ++i) {
        if (i) result += ", ";
        result += expressions[i]->simple_string(fields);
    }
    return result + ", " + std::to_string(limit());
}
std::string WindowGroupLimit::code_arguments() const {
    return window_list(partition_spec(), true) + ',' + window_list(order_spec(), true) + ',' + rank_like_function()->as_code() + ',' +
        std::to_string(limit()) + ',' + child()->as_code();
}
WindowGroupLimit::JsonFields WindowGroupLimit::json_fields() const {
    return {{"partitionSpec", window_list(partition_spec(), false)}, {"orderSpec", window_list(order_spec(), false)},
        {"rankLikeFunction", rank_like_function()->to_json()}, {"limit", std::to_string(limit())}, {"child", child()->to_json()}};
}
} // namespace lemo::catalyst
