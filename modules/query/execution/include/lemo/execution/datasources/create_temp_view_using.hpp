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
#include "lemo/execution/command/table_creation_descriptions.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/util/case_insensitive_string_map.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <regex>
#include <locale>
namespace lemo::execution::datasources {
namespace temp_view_description_detail {
inline std::map<std::string, std::string> redact_options(std::map<std::string, std::string> options) {
    const auto conf = sql::internal::SQLConf::get();
    if (!conf) throw catalyst::UnsupportedMetadataOperation("temporary-view diagnostic requires active SQLConf");
    const std::vector<std::pair<std::string, std::string>> patterns{
        {"spark.sql.redaction.options.regex", "(?i)url"},
        {"spark.redaction.regex", "(?i)secret|password|token|access[.]?key"}};
    for (const auto &setting : patterns) {
        const auto configured = conf->get_conf_string(setting.first, setting.second);
        if (!configured || (!configured->empty() && *configured != setting.second))
            throw catalyst::UnsupportedMetadataOperation("custom Java redaction regex is not qualified for temporary-view diagnostics");
        std::regex pattern;
        pattern.imbue(std::locale::classic());
        if (!configured->empty()) pattern.assign(configured->substr(4), std::regex::icase);
        for (auto &entry : options) if (configured->empty() || std::regex_search(entry.first, pattern) || std::regex_search(entry.second, pattern))
            entry.second = "*********(redacted)";
    }
    return options;
}
}
// Spark 4.0.1 execution/datasources/ddl.scala:76-148. Schema/options
// declarations only; no DataSource inference, lookup, analysis or view write.
class CreateTempViewUsing final : public command::LeafRunnableCommand {
    using Schema = std::optional<catalyst::QualifiedNative<catalyst::PlanSchema>>;
    using Fields = catalyst::PlanningFields<command::table_description_detail::IdentifierFields, Schema, bool, bool, std::string, std::map<std::string, std::string>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; Fields fields; };
    friend struct catalyst::NodeFactory<CreateTempViewUsing>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier table_ident, std::optional<catalyst::PlanSchema> schema,
            bool replace, bool global, std::string provider, std::map<std::string, std::string> options) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<command::RunnableCommand>::prepare_children(access, {});
        if (table_ident.database) throw catalyst::AnalysisException("_LEGACY_ERROR_TEMP_1292", "", {{"tableIdent", table_ident.quoted_string()}}, catalyst::CurrentOrigin::get(),
            "Temporary view should not have specified a database");
        Schema stored;
        if (schema) stored.emplace(catalyst::qualify_native(std::move(*schema)));
        return {std::move(origin), std::move(children), Fields(std::make_tuple(command::table_description_detail::store_identifier(std::move(table_ident)), std::move(stored), replace, global, std::move(provider), std::move(options)))};
    }
public:
    CreateTempViewUsing(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::TableIdentifier table_ident() const { return command::table_description_detail::identifier(fields_.get<0>()); }
    std::optional<catalyst::PlanSchema> user_specified_schema() const { return fields_.get<1>() ? std::optional<catalyst::PlanSchema>{fields_.get<1>()->get()} : std::nullopt; }
    bool replace() const { return fields_.get<2>(); }
    bool global() const { return fields_.get<3>(); }
    const std::string &provider() const { return fields_.get<4>(); }
    const std::map<std::string, std::string> &options() const { return fields_.get<5>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("CreateTempViewUsing LP has no enabled data-source view consumer"); }
    std::string node_name() const override { return "CreateTempViewUsing"; }
    std::string arg_string(int32_t) const override {
        return "[tableIdent:" + table_ident().quoted_string() + ' ' + (user_specified_schema() ? schema_text() + ' ' : "") + "replace:" + (replace() ? "true" : "false") +
            " provider:" + provider() + ' ' + command::table_description_detail::json(temp_view_description_detail::redact_options(options()));
    }
    std::string code_arguments() const override { return command::table_description_detail::json(fields_.get<0>()) + ',' + schema_text() + ',' + (replace() ? "true" : "false") + ',' + (global() ? "true" : "false") + ',' + quote_json(provider()) + ',' + command::table_description_detail::json(options()); }
    JsonFields json_fields() const override { return {{"tableIdent", command::table_description_detail::json(fields_.get<0>())}, {"userSpecifiedSchema", schema_text()}, {"replace", replace() ? "true" : "false"},
        {"global", global() ? "true" : "false"}, {"provider", quote_json(provider())}, {"options", command::table_description_detail::json(options())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("CreateTempViewUsing is a leaf");
        auto access = CurrentAccess::get(); return catalyst::NodeFactory<CreateTempViewUsing>::make(access, table_ident(), user_specified_schema(), replace(), global(), provider(), options());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("CreateTempViewUsing has no expression fields");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const CreateTempViewUsing &>(plan);
        const auto a = user_specified_schema(), b = other.user_specified_schema();
        return table_ident() == other.table_ident() && a.has_value() == b.has_value() && (!a || a->fields == b->fields) && replace() == other.replace() && global() == other.global() && provider() == other.provider() && options() == other.options();
    }
    size_t parameter_hash() const override {
        size_t hash = std::hash<std::string>{}(command::table_description_detail::json(fields_.get<0>())); const auto schema = user_specified_schema();
        hash = hash * 31 + schema.has_value(); if (schema) for (const auto &field : schema->fields) hash = hash * 31 + field.hash_code();
        hash = hash * 31 + replace(); hash = hash * 31 + global(); hash = hash * 31 + std::hash<std::string>{}(provider());
        for (const auto &entry : options()) { hash = hash * 31 + std::hash<std::string>{}(entry.first); hash = hash * 31 + std::hash<std::string>{}(entry.second); }
        return hash;
    }
private:
    std::string schema_text() const { const auto schema = user_specified_schema(); return schema ? command::column_schema_detail::schema_json(*schema) : "null"; }
    Fields fields_;
};
} // namespace lemo::execution::datasources
