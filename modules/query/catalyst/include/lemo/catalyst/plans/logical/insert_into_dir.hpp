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
#include "lemo/catalyst/catalog/catalog_table.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"

namespace lemo::catalyst {
// basicLogicalOperators.scala:764-780. Storage is owned declaration metadata;
// this node neither writes files nor selects a physical writer.
class InsertIntoDir final : public CTEInChildren<UnaryNode> {
private:
    using Base = CTEInChildren<UnaryNode>;
    using Text = std::optional<std::string>;
    using Properties = std::map<std::string, std::string>;
    using Fields = PlanningFields<bool, Text, Text, Text, Text, bool, Properties, Text, bool>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        Fields fields;
    };
    friend struct NodeFactory<InsertIntoDir>;
    static GCArgs prepare(PlanningOwnerAccess &access, bool local, CatalogStorageFormat storage,
            Text provider, Ptr child, bool overwrite = true) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), Fields(std::make_tuple(local,
            std::move(storage.location_uri), std::move(storage.input_format), std::move(storage.output_format),
            std::move(storage.serde), storage.compressed, std::move(storage.properties), std::move(provider), overwrite))};
    }
public:
    InsertIntoDir(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    bool is_local() const { return fields_.get<0>(); }
    CatalogStorageFormat storage() const {
        return {fields_.get<1>(), fields_.get<2>(), fields_.get<3>(), fields_.get<4>(), fields_.get<5>(), fields_.get<6>()};
    }
    const Text &provider() const { return fields_.get<7>(); }
    bool overwrite() const { return fields_.get<8>(); }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override { return {}; }
    Attributes metadata_output() const override { return {}; }
    bool resolved() const override { return false; }
    std::string node_name() const override { return "InsertIntoDir"; }
    std::string arg_string(int32_t) const override {
        return std::string("isLocal=") + (is_local() ? "true" : "false") +
            ",provider=" + (provider() ? quote_json(*provider()) : "None") +
            ",overwrite=" + (overwrite() ? "true" : "false");
    }
    std::string code_arguments() const override { return arg_string(25) + ',' + child()->as_code(); }
    JsonFields json_fields() const override {
        const auto text = [](const Text &value) { return value ? quote_json(*value) : "null"; };
        std::string properties = "{";
        for (const auto &entry : fields_.get<6>()) {
            if (properties.size() > 1) properties += ',';
            properties += quote_json(entry.first) + ':' + quote_json(entry.second);
        }
        return {{"isLocal", is_local() ? "true" : "false"}, {"locationUri", text(fields_.get<1>())},
            {"inputFormat", text(fields_.get<2>())}, {"outputFormat", text(fields_.get<3>())},
            {"serde", text(fields_.get<4>())}, {"compressed", fields_.get<5>() ? "true" : "false"},
            {"properties", properties + '}'}, {"provider", text(provider())},
            {"overwrite", overwrite() ? "true" : "false"}, {"child", child()->to_json()}};
    }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<InsertIntoDir>::make(access, is_local(), storage(), provider(), children.at(0), overwrite());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("InsertIntoDir has no expression fields");
        auto access = CurrentAccess::get();
        return NodeFactory<InsertIntoDir>::make(access, is_local(), storage(), provider(), child(), overwrite());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const InsertIntoDir &>(plan);
        return is_local() == other.is_local() && storage() == other.storage() &&
            provider() == other.provider() && overwrite() == other.overwrite();
    }
    size_t parameter_hash() const override {
        size_t hash = is_local();
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        const auto text = [&](const Text &value) { add(value.has_value()); if (value) add(std::hash<std::string>{}(*value)); };
        text(fields_.get<1>()); text(fields_.get<2>()); text(fields_.get<3>()); text(fields_.get<4>());
        add(fields_.get<5>());
        for (const auto &entry : fields_.get<6>()) { add(std::hash<std::string>{}(entry.first)); add(std::hash<std::string>{}(entry.second)); }
        text(provider()); add(overwrite());
        return hash;
    }
private:
    Fields fields_;
};
} // namespace lemo::catalyst
