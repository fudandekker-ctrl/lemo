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
#include "cspark/catalyst/analysis/unresolved_plan.hpp"
#include "cspark/catalyst/catalog/catalog_plugin.hpp"
#include "cspark/catalyst/catalog/identifier.hpp"
#include <map>
namespace cspark::catalyst {
class UnresolvedFunctionName final : public UnresolvedLeafNode {
public:
    UnresolvedFunctionName(std::vector<std::string> identifier,std::string command,bool persistent,
        std::optional<std::string> mismatch_hint,std::optional<std::vector<std::string>> qualified_name={})
        : identifier_(std::move(identifier)),command_(std::move(command)),persistent_(persistent),
          mismatch_hint_(std::move(mismatch_hint)),qualified_name_(std::move(qualified_name)) {}
    const auto &multipart_identifier() const { return identifier_; }
    const auto &command_name() const { return command_; }
    bool require_persistent() const { return persistent_; }
    const auto &func_type_mismatch_hint() const { return mismatch_hint_; }
    const auto &possible_qualified_name() const { return qualified_name_; }
    std::string node_name() const override { return "UnresolvedFunctionName"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UNRESOLVED_FUNC}; }
private:
    const std::vector<std::string> identifier_;
    const std::string command_;
    const bool persistent_;
    const std::optional<std::string> mismatch_hint_;
    const std::optional<std::vector<std::string>> qualified_name_;
};
class UnresolvedNamespace final : public UnresolvedLeafNode {
public:
    UnresolvedNamespace(std::vector<std::string> multipart_identifier, bool fetch_metadata = false)
        : identifier_(std::move(multipart_identifier)), fetch_(fetch_metadata) {}
    const auto &multipart_identifier() const { return identifier_; }
    bool fetch_metadata() const { return fetch_; }
    std::string node_name() const override { return "UnresolvedNamespace"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    const std::vector<std::string> identifier_;
    const bool fetch_;
};
class UnresolvedIdentifier final : public UnresolvedLeafNode {
public:
    UnresolvedIdentifier(std::vector<std::string> name_parts, bool allow_temp = false)
        : parts_(std::move(name_parts)), allow_temp_(allow_temp) {}
    const auto &name_parts() const { return parts_; }
    bool allow_temp() const { return allow_temp_; }
    std::string node_name() const override { return "UnresolvedIdentifier"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    const std::vector<std::string> parts_;
    const bool allow_temp_;
};
class CurrentNamespace final : public UnresolvedLeafNode {
public:
    static const std::shared_ptr<const CurrentNamespace> &instance();
    std::string node_name() const override { return "CurrentNamespace"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
private:
    CurrentNamespace() = default;
};
class LeafNodeWithoutStats : public LeafNode {
public:
    Statistics stats(const StatisticsOptions &) const override { return Statistics::dummy(); }
};
class ResolvedNamespace final : public LeafNodeWithoutStats {
public:
    using Properties = std::map<std::string, std::string>;
    ResolvedNamespace(std::shared_ptr<CatalogPlugin> catalog, std::vector<std::string> name_space, Properties metadata = {});
    const auto &catalog() const { return catalog_; }
    const auto &name_space() const { return namespace_; }
    const Properties &metadata() const { return metadata_; }
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "ResolvedNamespace"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    const std::shared_ptr<CatalogPlugin> catalog_;
    const std::vector<std::string> namespace_;
    const Properties metadata_;
};
class ResolvedIdentifier final : public LeafNodeWithoutStats {
public:
    ResolvedIdentifier(std::shared_ptr<CatalogPlugin> catalog, std::shared_ptr<const Identifier> identifier);
    const auto &catalog() const { return catalog_; }
    const auto &identifier() const { return identifier_; }
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "ResolvedIdentifier"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    const std::shared_ptr<CatalogPlugin> catalog_;
    const std::shared_ptr<const Identifier> identifier_;
};
// Source placeholder object for temp view names, not an actual system catalog.
class FakeSystemCatalog final : public CatalogPlugin {
public:
    static const std::shared_ptr<FakeSystemCatalog> &instance();
    void initialize(std::string, CaseInsensitiveStringMap) override {}
    std::string name() const override { return "system"; }
private:
    FakeSystemCatalog() = default;
};
} // namespace cspark::catalyst
