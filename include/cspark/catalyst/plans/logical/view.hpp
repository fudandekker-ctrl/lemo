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
#include "cspark/catalyst/catalog/catalog_table.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
namespace cspark::catalyst {
class View final : public UnaryNode {
public:
    View(CatalogTable desc, bool is_temp_view, Ptr child);
    const CatalogTable &desc() const { return desc_; }
    bool is_temp_view() const { return is_temp_view_; }
    bool is_temp_view_storing_analyzed_plan() const {
        return is_temp_view_ && desc_.properties.count(CatalogTable::view_storing_analyzed_plan) != 0;
    }
    Attributes output() const override { return child()->output(); }
    Attributes metadata_output() const override { return {}; }
    std::string node_name() const override { return "View"; }
    std::string arg_string(size_t) const override { return desc_.identifier.to_string(); }
    std::string code_arguments() const override { return quote_json(desc_.identifier.to_string()) + "," + child()->as_code(); }
    JsonFields json_fields() const override { return {{"identifier",quote_json(desc_.identifier.to_string())},{"isTempView",is_temp_view_?"true":"false"},{"child",child()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr do_canonicalize() const override;
    bool same_parameters(const LogicalPlan &p) const override {
        const auto &o = static_cast<const View &>(p); return is_temp_view_ == o.is_temp_view_ && desc_ == o.desc_;
    }
    size_t parameter_hash() const override { return desc_.hash_code() ^ size_t(is_temp_view_); }
private:
    const CatalogTable desc_;
    const bool is_temp_view_;
};
} // namespace cspark::catalyst
