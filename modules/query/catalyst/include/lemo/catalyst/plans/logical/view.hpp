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
#include "lemo/catalyst/catalog/planning_native_catalog_table.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
namespace lemo::sql::internal { class SQLConf; }
namespace lemo::catalyst {
class View final : public UnaryNode {
private:
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<QualifiedNative<CatalogTable>, bool> fields;
    };
    friend struct NodeFactory<View>;
    static GCArgs prepare(PlanningOwnerAccess &, CatalogTable, bool, Ptr);
public:
    // Source companion implementation lives in analysis: it consumes Analyzer
    // configuration policy without creating a plans -> analysis link edge.
    static std::shared_ptr<sql::internal::SQLConf> effective_sql_conf(
        const std::map<std::string,std::string> &, bool is_temp_view, const std::string &create_spark_version = "");
    View(PlanningOwnerAccess &, GCArgs &&) noexcept;
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor); fields_.Trace(visitor); }
    const CatalogTable &desc() const { return fields_.get<0>().get(); }
    bool is_temp_view() const { return fields_.get<1>(); }
    bool is_temp_view_storing_analyzed_plan() const {
        return is_temp_view() && desc().properties.count(CatalogTable::view_storing_analyzed_plan) != 0;
    }
    Attributes output() const override { return child()->output(); }
    Attributes metadata_output() const override { return {}; }
    std::string node_name() const override { return "View"; }
    std::string arg_string(int32_t) const override { return desc().identifier.to_string(); }
    std::string code_arguments() const override { return quote_json(desc().identifier.to_string()) + "," + child()->as_code(); }
    JsonFields json_fields() const override { return {{"identifier",quote_json(desc().identifier.to_string())},{"isTempView",is_temp_view()?"true":"false"},{"child",child()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr do_canonicalize() const override;
    bool same_parameters(const LogicalPlan &p) const override {
        const auto &o = static_cast<const View &>(p); return is_temp_view() == o.is_temp_view() && desc() == o.desc();
    }
    size_t parameter_hash() const override { return desc().hash_code() ^ size_t(is_temp_view()); }
private:
    PlanningFields<QualifiedNative<CatalogTable>, bool> fields_;
};
} // namespace lemo::catalyst
