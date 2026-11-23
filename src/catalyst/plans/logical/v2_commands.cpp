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
    Attributes result;
    for (const auto &expression : expressions) {
        auto attribute = std::dynamic_pointer_cast<const Attribute>(expression);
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
    return {std::make_shared<AttributeReference>("info_name", duckdb::LogicalType::VARCHAR, false,
                MetadataBuilder().put("comment", std::string("name of the namespace info")).build()),
            std::make_shared<AttributeReference>("info_value", duckdb::LogicalType::VARCHAR, true,
                MetadataBuilder().put("comment", std::string("value of the namespace info")).build())};
}
LogicalPlan::Attributes ShowNamespaces::get_output_attrs() {
    return {std::make_shared<AttributeReference>("namespace", duckdb::LogicalType::VARCHAR, false)};
}
LogicalPlan::Attributes ShowTables::get_output_attrs() {
    return {std::make_shared<AttributeReference>("namespace", duckdb::LogicalType::VARCHAR, false),
            std::make_shared<AttributeReference>("tableName", duckdb::LogicalType::VARCHAR, false),
            std::make_shared<AttributeReference>("isTemporary", duckdb::LogicalType::BOOLEAN, false)};
}
LogicalPlan::Attributes ShowTableProperties::get_output_attrs() {
    return {std::make_shared<AttributeReference>("key", duckdb::LogicalType::VARCHAR, false),
            std::make_shared<AttributeReference>("value", duckdb::LogicalType::VARCHAR, false)};
}
DescribeNamespace::DescribeNamespace(Ptr plan, bool extended, Attributes output)
    : UnaryCommand(std::move(plan)), extended_(std::move(extended)), output_(std::move(output)) { check_output(output_); }
LogicalPlan::Ptr DescribeNamespace::copy_with_expressions(Expressions expressions) const {
    return with_output(checked_attributes(expressions));
}
bool DescribeNamespace::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const DescribeNamespace &>(plan);
    return extended_ == other.extended_ && same_command_output(output_, other.output_);
}
size_t DescribeNamespace::parameter_hash() const { return output_hash(output_, std::hash<bool>{}(extended_)); }
std::string DescribeNamespace::arg_string(size_t) const { return (extended_ ? "true" : "false"); }
std::string DescribeNamespace::code_arguments() const { return child()->as_code() + ',' + (extended_ ? "true" : "false") + ',' + output_json(output_); }
DescribeNamespace::JsonFields DescribeNamespace::json_fields() const {
    return {{"namespace_plan", child()->to_json()}, {"extended", (extended_ ? "true" : "false")}, {"output", output_json(output_)}};
}
ShowNamespaces::ShowNamespaces(Ptr plan, std::optional<std::string> pattern, Attributes output)
    : UnaryCommand(std::move(plan)), pattern_(std::move(pattern)), output_(std::move(output)) { check_output(output_); }
LogicalPlan::Ptr ShowNamespaces::copy_with_expressions(Expressions expressions) const {
    return with_output(checked_attributes(expressions));
}
bool ShowNamespaces::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const ShowNamespaces &>(plan);
    return pattern_ == other.pattern_ && same_command_output(output_, other.output_);
}
size_t ShowNamespaces::parameter_hash() const { return output_hash(output_, option_hash(pattern_)); }
std::string ShowNamespaces::arg_string(size_t) const { return option_text(pattern_); }
std::string ShowNamespaces::code_arguments() const { return child()->as_code() + ',' + option_text(pattern_) + ',' + output_json(output_); }
ShowNamespaces::JsonFields ShowNamespaces::json_fields() const {
    return {{"namespace_plan", child()->to_json()}, {"pattern", option_text(pattern_)}, {"output", output_json(output_)}};
}
ShowTables::ShowTables(Ptr plan, std::optional<std::string> pattern, Attributes output)
    : UnaryCommand(std::move(plan)), pattern_(std::move(pattern)), output_(std::move(output)) { check_output(output_); }
LogicalPlan::Ptr ShowTables::copy_with_expressions(Expressions expressions) const {
    return with_output(checked_attributes(expressions));
}
bool ShowTables::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const ShowTables &>(plan);
    return pattern_ == other.pattern_ && same_command_output(output_, other.output_);
}
size_t ShowTables::parameter_hash() const { return output_hash(output_, option_hash(pattern_)); }
std::string ShowTables::arg_string(size_t) const { return option_text(pattern_); }
std::string ShowTables::code_arguments() const { return child()->as_code() + ',' + option_text(pattern_) + ',' + output_json(output_); }
ShowTables::JsonFields ShowTables::json_fields() const {
    return {{"namespace_plan", child()->to_json()}, {"pattern", option_text(pattern_)}, {"output", output_json(output_)}};
}
ShowTableProperties::ShowTableProperties(Ptr plan, std::optional<std::string> property_key, Attributes output)
    : UnaryCommand(std::move(plan)), property_key_(std::move(property_key)), output_(std::move(output)) { check_output(output_); }
LogicalPlan::Ptr ShowTableProperties::copy_with_expressions(Expressions expressions) const {
    return with_output(checked_attributes(expressions));
}
bool ShowTableProperties::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const ShowTableProperties &>(plan);
    return property_key_ == other.property_key_ && same_command_output(output_, other.output_);
}
size_t ShowTableProperties::parameter_hash() const { return output_hash(output_, option_hash(property_key_)); }
std::string ShowTableProperties::arg_string(size_t) const { return option_text(property_key_); }
std::string ShowTableProperties::code_arguments() const { return child()->as_code() + ',' + option_text(property_key_) + ',' + output_json(output_); }
ShowTableProperties::JsonFields ShowTableProperties::json_fields() const {
    return {{"table", child()->to_json()}, {"property_key", option_text(property_key_)}, {"output", output_json(output_)}};
}
namespace {
std::string identifier_json(const std::vector<std::string> &names) {
    std::string result="[";for(const auto &name:names){if(result.size()>1)result+=',';result+=AnyTreeNode::quote_json(name);}return result+"]";
}
void no_command_expressions(bool empty) { if(!empty)throw std::invalid_argument("command has no expression arguments"); }
}
std::string NoopCommand::arg_string(size_t) const { return quote_json(command_)+", "+identifier_json(identifier_); }
LogicalPlan::JsonFields NoopCommand::json_fields() const { return {{"commandName",quote_json(command_)},{"multipartIdentifier",identifier_json(identifier_)}}; }
LogicalPlan::Ptr NoopCommand::copy_with_expressions(Expressions e) const { no_command_expressions(e.empty());return std::make_shared<NoopCommand>(command_,identifier_); }
LogicalPlan::Ptr NoopCommand::copy_with_children(Children c) const { no_command_expressions(c.empty());return std::make_shared<NoopCommand>(command_,identifier_); }
bool NoopCommand::same_parameters(const LogicalPlan &p) const { const auto &other=static_cast<const NoopCommand &>(p);return command_==other.command_&&identifier_==other.identifier_; }
size_t NoopCommand::parameter_hash() const { size_t hash=std::hash<std::string>{}(command_);for(const auto &part:identifier_)hash^=std::hash<std::string>{}(part)+(hash<<6)+(hash>>2);return hash; }
LogicalPlan::Ptr UncacheTable::mark_as_analyzed(const AnalysisContext &) const { return std::make_shared<UncacheTable>(table(),if_exists_,true); }
std::string UncacheTable::arg_string(size_t) const { return std::string(if_exists_?"true":"false")+", "+(is_analyzed_?"true":"false"); }
LogicalPlan::JsonFields UncacheTable::json_fields() const { return {{"table",table()->to_json()},{"ifExists",if_exists_?"true":"false"},{"isAnalyzed",is_analyzed_?"true":"false"}}; }
LogicalPlan::Ptr UncacheTable::copy_with_expressions(Expressions e) const { no_command_expressions(e.empty());return std::make_shared<UncacheTable>(table(),if_exists_,is_analyzed_); }
LogicalPlan::Ptr UncacheTable::copy_with_children(Children children) const {
    if(is_analyzed_) {
        if(!children.empty())throw std::invalid_argument("analyzed UncacheTable has no ordinary children");
        // C++ TreeNode::clone dispatches through this copy operation even for
        // zero ordinary children. Keep the hidden source field intact.
        return std::make_shared<UncacheTable>(table(),if_exists_,true);
    }
    return std::make_shared<UncacheTable>(children.at(0),if_exists_,false);
}
bool UncacheTable::same_parameters(const LogicalPlan &p) const { const auto &other=static_cast<const UncacheTable &>(p);return if_exists_==other.if_exists_&&is_analyzed_==other.is_analyzed_&&(!is_analyzed_||table()->fast_equals(*other.table())); }
size_t UncacheTable::parameter_hash() const { return size_t(if_exists_)^(size_t(is_analyzed_)<<1)^(is_analyzed_?table()->hash_code():0); }
LogicalPlan::Ptr DropFunction::copy_with_expressions(Expressions e) const { no_command_expressions(e.empty());return std::make_shared<DropFunction>(child(),if_exists_); }
} // namespace cspark::catalyst
