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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/analysis/multi_instance_relation.hpp"
#include "cspark/catalyst/analysis/named_relation.hpp"
#include "cspark/catalyst/catalog/table.hpp"
#include "cspark/catalyst/catalog/catalog_plugin.hpp"
#include "cspark/catalyst/catalog/identifier.hpp"
#include "cspark/catalyst/catalog/function_catalog.hpp"
namespace cspark::catalyst {
class DataSourceV2RelationBase : public LeafNode, public MultiInstanceRelation, public NamedRelation {
public:
    DataSourceV2RelationBase(std::shared_ptr<const Table>, Attributes,
        std::shared_ptr<CatalogPlugin>, std::shared_ptr<const Identifier>, CaseInsensitiveStringMap);
    Attributes output() const override { return output_; }
    const std::shared_ptr<const Table> &table() const { return table_; }
    const std::shared_ptr<CatalogPlugin> &catalog() const { return catalog_; }
    const std::shared_ptr<const Identifier> &identifier() const { return identifier_; }
    const CaseInsensitiveStringMap &options() const { return *options_; }
    std::shared_ptr<FunctionCatalog> fun_catalog() const;
    std::string name() const override;
    bool skip_schema_resolution() const override;
    Statistics compute_stats(const StatisticsOptions &) const override;
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {output_.begin(), output_.end()}; }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    const std::shared_ptr<const Table> table_;
    const Attributes output_;
    const std::shared_ptr<CatalogPlugin> catalog_;
    const std::shared_ptr<const Identifier> identifier_;
    // Owned native string-map payload only. The Table/output/catalog/identifier
    // retain their separate, unchanged legacy shared planning references.
    const std::unique_ptr<const CaseInsensitiveStringMap> options_;
private:
    struct Prepared {
        PreparedOrigin origin;
        LeafLike<LogicalPlan>::PreparedChildren children;
        std::shared_ptr<const Table> table;
        Attributes output;
        std::shared_ptr<CatalogPlugin> catalog;
        std::shared_ptr<const Identifier> identifier;
        std::unique_ptr<const CaseInsensitiveStringMap> options;
    };
    static Prepared prepare(std::shared_ptr<const Table>, Attributes,
        std::shared_ptr<CatalogPlugin>, std::shared_ptr<const Identifier>, CaseInsensitiveStringMap &&);
    explicit DataSourceV2RelationBase(Prepared &&) noexcept;
};
class DataSourceV2Relation final : public ExposesMetadataColumns<DataSourceV2RelationBase> {
public:
    using ExposesMetadataColumns<DataSourceV2RelationBase>::ExposesMetadataColumns;
    static std::shared_ptr<const DataSourceV2Relation> create(std::shared_ptr<const Table>,
        std::shared_ptr<CatalogPlugin> = {}, std::shared_ptr<const Identifier> = {},
        CaseInsensitiveStringMap = CaseInsensitiveStringMap{});
    Ptr new_instance() const override;
    Attributes metadata_output() const override;
    Ptr with_metadata_columns() const override;
    std::string node_name() const override { return "DataSourceV2Relation"; }
protected:
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
};
} // namespace cspark::catalyst
