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
#include "cspark/catalyst/plans/logical/command.hpp"
#include "cspark/catalyst/plans/logical/column_definition.hpp"
#include "cspark/catalyst/plans/logical/supports_subquery.hpp"
namespace cspark::catalyst {
// Source KeepAnalyzedQuery is a command role. A C++ mixin avoids a duplicate
// Command/TreeNode base for source UnaryCommand combinations.
class KeepAnalyzedQuery {
public:
    virtual ~KeepAnalyzedQuery() = default;
    virtual std::shared_ptr<const Command> store_analyzed_query() const = 0;
};

// Spark v2Commands.scala: logical descriptor only; execution is separate.
class NoopCommand final : public LeafCommand {
public:
    NoopCommand(std::string command_name,std::vector<std::string> identifier)
        : command_(std::move(command_name)),identifier_(std::move(identifier)) {}
    const auto &command_name() const { return command_; }
    const auto &multipart_identifier() const { return identifier_; }
    std::string node_name() const override { return "NoopCommand"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    const std::string command_;
    const std::vector<std::string> identifier_;
};
class UncacheTable final : public AnalysisOnlyCommand {
public:
    UncacheTable(Ptr table,bool if_exists,bool is_analyzed=false)
        : table_plan_{std::move(table)},if_exists_(if_exists),is_analyzed_(is_analyzed) {
        if(!table_plan_[0])throw std::invalid_argument("null UncacheTable target");
    }
    const Ptr &table() const { return table_plan_[0]; }
    bool if_exists() const { return if_exists_; }
    bool is_analyzed() const override { return is_analyzed_; }
    const Children &children_to_analyze() const override { return table_plan_; }
    Ptr mark_as_analyzed(const AnalysisContext &) const override;
    std::string node_name() const override { return "UncacheTable"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    const Children table_plan_;
    const bool if_exists_,is_analyzed_;
};
class DropFunction final : public UnaryCommand {
public:
    DropFunction(Ptr child,bool if_exists) : UnaryCommand(std::move(child)),if_exists_(if_exists) {}
    bool if_exists() const { return if_exists_; }
    std::string node_name() const override { return "DropFunction"; }
    std::string arg_string(size_t) const override { return if_exists_?"true":"false"; }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"ifExists",if_exists_?"true":"false"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override { return std::make_shared<DropFunction>(children.at(0),if_exists_); }
    bool same_parameters(const LogicalPlan &p) const override { return if_exists_==static_cast<const DropFunction &>(p).if_exists_; }
    size_t parameter_hash() const override { return size_t(if_exists_); }
private:
    const bool if_exists_;
};
class DescribeNamespace final : public UnaryCommand {
public:
    DescribeNamespace(Ptr namespace_plan, bool extended, Attributes output = get_output_attrs());
    static Attributes get_output_attrs();
    const Ptr &namespace_plan() const { return child(); }
    bool extended() const { return extended_; }
    Attributes output() const override { return output_; }
    std::shared_ptr<const DescribeNamespace> with_output(Attributes output) const { return std::make_shared<DescribeNamespace>(child(), extended_, std::move(output)); }
    std::string node_name() const override { return "DescribeNamespace"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return Expressions(output_.begin(), output_.end()); }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override { return std::make_shared<DescribeNamespace>(children.at(0), extended_, output_); }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    const bool extended_;
    const Attributes output_;
};
// Spark v2Commands.scala: logical descriptor only; execution is separate.
class ShowNamespaces final : public UnaryCommand {
public:
    ShowNamespaces(Ptr namespace_plan, std::optional<std::string> pattern, Attributes output = get_output_attrs());
    static Attributes get_output_attrs();
    const Ptr &namespace_plan() const { return child(); }
    std::optional<std::string> pattern() const { return pattern_; }
    Attributes output() const override { return output_; }
    std::shared_ptr<const ShowNamespaces> with_output(Attributes output) const { return std::make_shared<ShowNamespaces>(child(), pattern_, std::move(output)); }
    std::string node_name() const override { return "ShowNamespaces"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return Expressions(output_.begin(), output_.end()); }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override { return std::make_shared<ShowNamespaces>(children.at(0), pattern_, output_); }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    const std::optional<std::string> pattern_;
    const Attributes output_;
};
// Spark v2Commands.scala: logical descriptor only; execution is separate.
class ShowTables final : public UnaryCommand {
public:
    ShowTables(Ptr namespace_plan, std::optional<std::string> pattern, Attributes output = get_output_attrs());
    static Attributes get_output_attrs();
    const Ptr &namespace_plan() const { return child(); }
    std::optional<std::string> pattern() const { return pattern_; }
    Attributes output() const override { return output_; }
    std::shared_ptr<const ShowTables> with_output(Attributes output) const { return std::make_shared<ShowTables>(child(), pattern_, std::move(output)); }
    std::string node_name() const override { return "ShowTables"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return Expressions(output_.begin(), output_.end()); }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override { return std::make_shared<ShowTables>(children.at(0), pattern_, output_); }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    const std::optional<std::string> pattern_;
    const Attributes output_;
};
// Spark v2Commands.scala: logical descriptor only; execution is separate.
class ShowTableProperties final : public UnaryCommand {
public:
    ShowTableProperties(Ptr table, std::optional<std::string> property_key, Attributes output = get_output_attrs());
    static Attributes get_output_attrs();
    const Ptr &table() const { return child(); }
    std::optional<std::string> property_key() const { return property_key_; }
    Attributes output() const override { return output_; }
    std::shared_ptr<const ShowTableProperties> with_output(Attributes output) const { return std::make_shared<ShowTableProperties>(child(), property_key_, std::move(output)); }
    std::string node_name() const override { return "ShowTableProperties"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return Expressions(output_.begin(), output_.end()); }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override { return std::make_shared<ShowTableProperties>(children.at(0), property_key_, output_); }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    const std::optional<std::string> property_key_;
    const Attributes output_;
};
class CreateVariable final : public UnaryCommand, public SupportsSubquery {
public:
    CreateVariable(Ptr name, std::shared_ptr<const DefaultValueExpression> expression, bool replace)
        : UnaryCommand(std::move(name)), expression_(std::move(expression)), replace_(replace) { if (!expression_) throw std::invalid_argument("null variable default expression"); }
    const Ptr &name() const { return child(); }
    const auto &default_expr() const { return expression_; }
    bool replace() const { return replace_; }
    std::string node_name() const override { return "CreateVariable"; }
    std::string arg_string(size_t) const override { return replace_ ? "true" : "false"; }
    std::string code_arguments() const override { return child()->as_code() + ',' + expression_->as_code() + ',' + arg_string(25); }
    JsonFields json_fields() const override { return {{"name", child()->to_json()}, {"defaultExpr", expression_->to_json()}, {"replace", replace_ ? "true" : "false"}}; }
protected:
    Expressions expression_arguments() const override { return {expression_}; }
    Ptr copy_with_expressions(Expressions e) const override {
        if (e.size() != 1) throw std::invalid_argument("CreateVariable expression arity");
        auto value = std::dynamic_pointer_cast<const DefaultValueExpression>(e[0]);
        if (!value) throw std::invalid_argument("CreateVariable requires DefaultValueExpression");
        return std::make_shared<CreateVariable>(child(), std::move(value), replace_);
    }
    Ptr copy_with_children(Children c) const override { return std::make_shared<CreateVariable>(c.at(0), expression_, replace_); }
    bool same_parameters(const LogicalPlan &p) const override { const auto &o = static_cast<const CreateVariable &>(p); return replace_ == o.replace_ && expression_->fast_equals(*o.expression_); }
    size_t parameter_hash() const override { return expression_->hash_code() ^ size_t(replace_); }
private:
    const std::shared_ptr<const DefaultValueExpression> expression_;
    const bool replace_;
};
class DropVariable final : public UnaryCommand {
public:
    DropVariable(Ptr name, bool if_exists) : UnaryCommand(std::move(name)), if_exists_(if_exists) {}
    const Ptr &name() const { return child(); }
    bool if_exists() const { return if_exists_; }
    std::string node_name() const override { return "DropVariable"; }
    std::string arg_string(size_t) const override { return if_exists_ ? "true" : "false"; }
    std::string code_arguments() const override { return child()->as_code() + ',' + arg_string(25); }
    JsonFields json_fields() const override { return {{"name", child()->to_json()}, {"ifExists", if_exists_ ? "true" : "false"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions e) const override { if (!e.empty()) throw std::invalid_argument("DropVariable has no expressions"); return std::make_shared<DropVariable>(child(), if_exists_); }
    Ptr copy_with_children(Children c) const override { return std::make_shared<DropVariable>(c.at(0), if_exists_); }
    bool same_parameters(const LogicalPlan &p) const override { return if_exists_ == static_cast<const DropVariable &>(p).if_exists_; }
    size_t parameter_hash() const override { return size_t(if_exists_); }
private:
    const bool if_exists_;
};
} // namespace cspark::catalyst
