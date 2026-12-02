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
#include "lemo/catalyst/plans/logical/command.hpp"
#include "lemo/catalyst/analysis/field_name.hpp"
#include <map>
namespace lemo::catalyst {
class CreateIndex final : public UnaryCommand {
public:
    using Properties = std::map<std::string, std::string>;
    using Columns = std::vector<std::pair<PlanningBorrow<const FieldName>, Properties>>;
private:
    using StoredColumns = std::vector<std::pair<cppgc::Member<const FieldName>, Properties>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<std::string, std::string, bool, StoredColumns, Properties> fields; };
    friend struct NodeFactory<CreateIndex>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr table, std::string index_name, std::string index_type, bool ignore_if_exists, Columns columns, Properties properties) {
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, {std::move(table)});
        StoredColumns stored;
        for (auto &entry : columns) {
            if (!entry.first) throw std::invalid_argument("CreateIndex requires FieldName columns");
            stored.emplace_back(access.member(entry.first), std::move(entry.second));
        }
        return {std::move(origin), std::move(children), {std::move(index_name), std::move(index_type), ignore_if_exists, std::move(stored), std::move(properties)}};
    }
public:
    CreateIndex(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr table() const { return child(); }
    const std::string &index_name() const { return fields_.get<0>(); }
    const std::string &index_type() const { return fields_.get<1>(); }
    bool ignore_if_exists() const { return fields_.get<2>(); }
    Columns columns() const {
        auto access = CurrentAccess::get(); Columns result;
        for (const auto &entry : fields_.get<3>()) result.emplace_back(access.local(entry.first), entry.second);
        return result;
    }
    const Properties &properties() const { return fields_.get<4>(); }
    bool resolved() const override {
        if (!table()->resolved()) return false;
        for (const auto &entry : columns()) if (!entry.first->resolved()) return false;
        return true;
    }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "CreateIndex"; }
    std::string arg_string(int32_t) const override { return quote_json(index_name()) + ',' + quote_json(index_type()); }
    std::string code_arguments() const override {
        std::string column_text = "[";
        for (const auto &entry : columns()) { if (column_text.size() > 1) column_text += ','; column_text += '[' + entry.first->as_code() + ',' + properties_json(entry.second) + ']'; }
        return table()->as_code() + ',' + quote_json(index_name()) + ',' + quote_json(index_type()) + ',' + (ignore_if_exists() ? "true" : "false") + ',' + column_text + "]," + properties_json(properties());
    }
    JsonFields json_fields() const override {
        std::string column_text = "[";
        for (const auto &entry : columns()) { if (column_text.size() > 1) column_text += ','; column_text += '[' + entry.first->to_json() + ',' + properties_json(entry.second) + ']'; }
        return {{"table", table()->to_json()}, {"indexName", quote_json(index_name())}, {"indexType", quote_json(index_type())}, {"ignoreIfExists", ignore_if_exists() ? "true" : "false"}, {"columns", column_text + ']'}, {"properties", properties_json(properties())}};
    }
protected:
    // QueryPlan does not recursively expand Tuple2 Product values.
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get(); return NodeFactory<CreateIndex>::make(access, children.at(0), index_name(), index_type(), ignore_if_exists(), columns(), properties());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("CreateIndex has no Product expressions");
        return copy_with_children({table()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const CreateIndex &>(plan); const auto own = columns(), theirs = other.columns();
        if (index_name() != other.index_name() || index_type() != other.index_type() || ignore_if_exists() != other.ignore_if_exists() || properties() != other.properties() || own.size() != theirs.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i].first->fast_equals(*theirs[i].first) || own[i].second != theirs[i].second) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = std::hash<std::string>{}(index_name());
        const auto mix = [&](size_t value) { hash = hash * 31 + value; };
        mix(std::hash<std::string>{}(index_type())); mix(size_t(ignore_if_exists())); mix(std::hash<std::string>{}(properties_json(properties())));
        for (const auto &entry : columns()) { mix(entry.first->hash_code()); mix(std::hash<std::string>{}(properties_json(entry.second))); }
        return hash;
    }
private:
    static std::string properties_json(const Properties &properties) {
        std::string text = "{";
        for (const auto &entry : properties) { if (text.size() > 1) text += ','; text += quote_json(entry.first) + ':' + quote_json(entry.second); }
        return text + '}';
    }
    PlanningFields<std::string, std::string, bool, StoredColumns, Properties> fields_;
};
} // namespace lemo::catalyst
