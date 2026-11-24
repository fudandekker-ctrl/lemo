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
#include "cspark/catalyst/plans/logical/v2_commands.hpp"
namespace cspark::catalyst {
namespace {
using Attributes = LogicalPlan::Attributes;
Attributes checked_attributes(const Expression::Children &expressions) {
    auto access = CurrentAccess::get();
    Attributes result;
    for (const auto &expression : expressions) {
        auto attribute = access.cast<const Attribute>(expression);
        if (!attribute) throw std::invalid_argument("command output must contain Attributes");
        result.push_back(std::move(attribute));
    }
    return result;
}
void check_output(const Attributes &output) {
    for (const auto &attribute : output) if (!attribute) throw std::invalid_argument("null command output Attribute");
}
bool same_command_output(const Attributes &a, const Attributes &b) {
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
    return true;
}
size_t output_hash(const Attributes &output, size_t seed) {
    for (const auto &attribute : output) seed ^= attribute->hash_code() + 0x9e3779b9 + (seed << 6) + (seed >> 2);
    return seed;
}
std::string output_json(const Attributes &output) {
    std::string result = "[";
    for (const auto &attribute : output) { if (result.size() > 1) result += ','; result += attribute->to_json(); }
    return result + ']';
}
std::string option_text(const std::optional<std::string> &value) { return value ? AnyTreeNode::quote_json(*value) : "null"; }
size_t option_hash(const std::optional<std::string> &value) { return value ? std::hash<std::string>{}(*value) + 1 : 0; }
} // namespace
LogicalPlan::Attributes DescribeNamespace::get_output_attrs() {
    auto access = CurrentAccess::get();
    return {NodeFactory<AttributeReference>::make(access, "info_name", duckdb::LogicalType::VARCHAR, false,
                MetadataBuilder().put("comment", std::string("name of the namespace info")).build()),
            NodeFactory<AttributeReference>::make(access, "info_value", duckdb::LogicalType::VARCHAR, true,
                MetadataBuilder().put("comment", std::string("value of the namespace info")).build())};
}
LogicalPlan::Attributes ShowNamespaces::get_output_attrs() {
    auto access = CurrentAccess::get();
    return {NodeFactory<AttributeReference>::make(access, "namespace", duckdb::LogicalType::VARCHAR, false)};
}
LogicalPlan::Attributes ShowTables::get_output_attrs() {
    auto access = CurrentAccess::get();
    return {NodeFactory<AttributeReference>::make(access, "namespace", duckdb::LogicalType::VARCHAR, false),
            NodeFactory<AttributeReference>::make(access, "tableName", duckdb::LogicalType::VARCHAR, false),
            NodeFactory<AttributeReference>::make(access, "isTemporary", duckdb::LogicalType::BOOLEAN, false)};
}
LogicalPlan::Attributes ShowTableProperties::get_output_attrs() {
    auto access = CurrentAccess::get();
    return {NodeFactory<AttributeReference>::make(access, "key", duckdb::LogicalType::VARCHAR, false),
            NodeFactory<AttributeReference>::make(access, "value", duckdb::LogicalType::VARCHAR, false)};
}
DescribeNamespace::GCArgs DescribeNamespace::prepare(PlanningOwnerAccess &access, Ptr plan, bool extended, Attributes output) {
    Children raw_children{std::move(plan)};
    auto origin = capture_origin();
    auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
    check_output(output);
    StoredOutput stored;
    stored.reserve(output.size());
    for (const auto &attribute : output) stored.push_back(access.member(attribute));
    return {std::move(origin), std::move(children), {std::move(extended), std::move(stored)}};
}
DescribeNamespace::DescribeNamespace(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
LogicalPlan::Ptr DescribeNamespace::copy_with_expressions(Expressions expressions) const {
    return with_output(checked_attributes(expressions));
}
bool DescribeNamespace::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const DescribeNamespace &>(plan);
    return extended() == other.extended() && same_command_output(output(), other.output());
}
size_t DescribeNamespace::parameter_hash() const { return output_hash(output(), std::hash<bool>{}(extended())); }
std::string DescribeNamespace::arg_string(size_t) const { return (extended() ? "true" : "false"); }
std::string DescribeNamespace::code_arguments() const { return child()->as_code() + ',' + (extended() ? "true" : "false") + ',' + output_json(output()); }
DescribeNamespace::JsonFields DescribeNamespace::json_fields() const {
    return {{"namespace_plan", child()->to_json()}, {"extended", (extended() ? "true" : "false")}, {"output", output_json(output())}};
}
ShowNamespaces::GCArgs ShowNamespaces::prepare(PlanningOwnerAccess &access, Ptr plan, std::optional<std::string> pattern, Attributes output) {
    Children raw_children{std::move(plan)};
    auto origin = capture_origin();
    auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
    check_output(output);
    StoredOutput stored;
    stored.reserve(output.size());
    for (const auto &attribute : output) stored.push_back(access.member(attribute));
    return {std::move(origin), std::move(children), {std::move(pattern), std::move(stored)}};
}
ShowNamespaces::ShowNamespaces(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
LogicalPlan::Ptr ShowNamespaces::copy_with_expressions(Expressions expressions) const {
    return with_output(checked_attributes(expressions));
}
bool ShowNamespaces::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const ShowNamespaces &>(plan);
    return pattern() == other.pattern() && same_command_output(output(), other.output());
}
size_t ShowNamespaces::parameter_hash() const { return output_hash(output(), option_hash(pattern())); }
std::string ShowNamespaces::arg_string(size_t) const { return option_text(pattern()); }
std::string ShowNamespaces::code_arguments() const { return child()->as_code() + ',' + option_text(pattern()) + ',' + output_json(output()); }
ShowNamespaces::JsonFields ShowNamespaces::json_fields() const {
    return {{"namespace_plan", child()->to_json()}, {"pattern", option_text(pattern())}, {"output", output_json(output())}};
}
ShowTables::GCArgs ShowTables::prepare(PlanningOwnerAccess &access, Ptr plan, std::optional<std::string> pattern, Attributes output) {
    Children raw_children{std::move(plan)};
    auto origin = capture_origin();
    auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
    check_output(output);
    StoredOutput stored;
    stored.reserve(output.size());
    for (const auto &attribute : output) stored.push_back(access.member(attribute));
    return {std::move(origin), std::move(children), {std::move(pattern), std::move(stored)}};
}
ShowTables::ShowTables(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
LogicalPlan::Ptr ShowTables::copy_with_expressions(Expressions expressions) const {
    return with_output(checked_attributes(expressions));
}
bool ShowTables::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const ShowTables &>(plan);
    return pattern() == other.pattern() && same_command_output(output(), other.output());
}
size_t ShowTables::parameter_hash() const { return output_hash(output(), option_hash(pattern())); }
std::string ShowTables::arg_string(size_t) const { return option_text(pattern()); }
std::string ShowTables::code_arguments() const { return child()->as_code() + ',' + option_text(pattern()) + ',' + output_json(output()); }
ShowTables::JsonFields ShowTables::json_fields() const {
    return {{"namespace_plan", child()->to_json()}, {"pattern", option_text(pattern())}, {"output", output_json(output())}};
}
ShowTableProperties::GCArgs ShowTableProperties::prepare(PlanningOwnerAccess &access, Ptr plan, std::optional<std::string> property_key, Attributes output) {
    Children raw_children{std::move(plan)};
    auto origin = capture_origin();
    auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
    check_output(output);
    StoredOutput stored;
    stored.reserve(output.size());
    for (const auto &attribute : output) stored.push_back(access.member(attribute));
    return {std::move(origin), std::move(children), {std::move(property_key), std::move(stored)}};
}
ShowTableProperties::ShowTableProperties(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
LogicalPlan::Ptr ShowTableProperties::copy_with_expressions(Expressions expressions) const {
    return with_output(checked_attributes(expressions));
}
bool ShowTableProperties::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const ShowTableProperties &>(plan);
    return property_key() == other.property_key() && same_command_output(output(), other.output());
}
size_t ShowTableProperties::parameter_hash() const { return output_hash(output(), option_hash(property_key())); }
std::string ShowTableProperties::arg_string(size_t) const { return option_text(property_key()); }
std::string ShowTableProperties::code_arguments() const { return child()->as_code() + ',' + option_text(property_key()) + ',' + output_json(output()); }
ShowTableProperties::JsonFields ShowTableProperties::json_fields() const {
    return {{"table", child()->to_json()}, {"property_key", option_text(property_key())}, {"output", output_json(output())}};
}
namespace {
std::string identifier_json(const std::vector<std::string> &names) {
    std::string result="[";for(const auto &name:names){if(result.size()>1)result+=',';result+=AnyTreeNode::quote_json(name);}return result+"]";
}
void no_command_expressions(bool empty) { if(!empty)throw std::invalid_argument("command has no expression arguments"); }
}
std::string NoopCommand::arg_string(size_t) const { return quote_json(command_name())+", "+identifier_json(multipart_identifier()); }
LogicalPlan::JsonFields NoopCommand::json_fields() const { return {{"commandName",quote_json(command_name())},{"multipartIdentifier",identifier_json(multipart_identifier())}}; }
LogicalPlan::Ptr NoopCommand::copy_with_expressions(Expressions e) const { no_command_expressions(e.empty());auto access = CurrentAccess::get();return NodeFactory<NoopCommand>::make(access, command_name(),multipart_identifier()); }
LogicalPlan::Ptr NoopCommand::copy_with_children(Children c) const { no_command_expressions(c.empty());auto access = CurrentAccess::get();return NodeFactory<NoopCommand>::make(access, command_name(),multipart_identifier()); }
bool NoopCommand::same_parameters(const LogicalPlan &p) const { const auto &other=static_cast<const NoopCommand &>(p);return command_name()==other.command_name()&&multipart_identifier()==other.multipart_identifier(); }
size_t NoopCommand::parameter_hash() const { size_t hash=std::hash<std::string>{}(command_name());for(const auto &part:multipart_identifier())hash^=std::hash<std::string>{}(part)+(hash<<6)+(hash>>2);return hash; }
LogicalPlan::Ptr UncacheTable::mark_as_analyzed(const AnalysisContext &) const { auto access = CurrentAccess::get();return NodeFactory<UncacheTable>::make(access, table(),if_exists(),true); }
std::string UncacheTable::arg_string(size_t) const { return std::string(if_exists()?"true":"false")+", "+(is_analyzed()?"true":"false"); }
LogicalPlan::JsonFields UncacheTable::json_fields() const { return {{"table",table()->to_json()},{"ifExists",if_exists()?"true":"false"},{"isAnalyzed",is_analyzed()?"true":"false"}}; }
LogicalPlan::Ptr UncacheTable::copy_with_expressions(Expressions e) const { no_command_expressions(e.empty());auto access = CurrentAccess::get();return NodeFactory<UncacheTable>::make(access, table(),if_exists(),is_analyzed()); }
LogicalPlan::Ptr UncacheTable::copy_with_children(Children children) const {
    if(is_analyzed()) {
        if(!children.empty())throw std::invalid_argument("analyzed UncacheTable has no ordinary children");
        // C++ TreeNode::clone dispatches through this copy operation even for
        // zero ordinary children. Keep the hidden source field intact.
        auto access = CurrentAccess::get();return NodeFactory<UncacheTable>::make(access, table(),if_exists(),true);
    }
    auto access = CurrentAccess::get();return NodeFactory<UncacheTable>::make(access, children.at(0),if_exists(),false);
}
bool UncacheTable::same_parameters(const LogicalPlan &p) const { const auto &other=static_cast<const UncacheTable &>(p);return if_exists()==other.if_exists()&&is_analyzed()==other.is_analyzed()&&(!is_analyzed()||table()->fast_equals(*other.table())); }
size_t UncacheTable::parameter_hash() const { return size_t(if_exists())^(size_t(is_analyzed())<<1)^(is_analyzed()?table()->hash_code():0); }
} // namespace cspark::catalyst
