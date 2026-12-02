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
#include "lemo/catalyst/plans/logical/v2_create_table_commands.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include <set>
namespace lemo::catalyst {
namespace v2_ctas_detail {
inline std::string sql_id(const std::vector<std::string> &parts) {
    struct Formatter final : lemo::sql::errors::DataTypeErrorsBase {};
    return Formatter{}.to_sql_id(parts);
}
inline bool find_nested_field(const PlanSchema &schema, const std::vector<std::string> &path) {
    if (path.empty()) throw std::invalid_argument("partition field reference must be nonempty");
    auto fields = schema.fields;
    std::vector<std::string> traversed;
    for (size_t depth = 0; depth < path.size(); ++depth) {
        const StructField *match = nullptr;
        size_t count = 0;
        for (const auto &field : fields) if (field.name == path[depth]) { match = &field; ++count; }
        if (count > 1) throw AnalysisException("AMBIGUOUS_COLUMN_OR_FIELD", "42702", {{"name", sql_id(path)}, {"n", std::to_string(count)}}, Origin{}, "ambiguous CTAS partition field");
        if (!match) return false;
        if (depth + 1 == path.size()) return true;
        const auto parent = *match;
        traversed.push_back(parent.name);
        if (!duckdb::StructType::IsStruct(parent.data_type))
            throw AnalysisException("INVALID_FIELD_NAME", "42000", {{"fieldName", sql_id(path)}, {"path", sql_id(traversed)}}, Origin{}, "CTAS partition path crosses a non-struct field");
        fields.clear();
        if (parent.type_annotations && !parent.type_annotations->fields().empty()) fields = parent.type_annotations->fields();
        else {
            if (parent.data_type.id() == duckdb::LogicalTypeId::TUPLE)
                throw UnsupportedMetadataOperation("CTAS partition reference requires annotated TUPLE field names");
            for (const auto &field : duckdb::StructType::GetChildTypes(parent.data_type)) fields.push_back({field.first.GetIdentifierName(), field.second, true, {}, {}});
        }
    }
    return false;
}
inline void collect_references(connector::Expression::Ptr expression, std::set<std::vector<std::string>> &references) {
    auto access = CurrentAccess::get();
    if (const auto reference = access.cast<const connector::NamedReference>(expression)) { references.insert(reference->field_names()); return; }
    for (const auto &child : expression->children()) collect_references(child, references);
}
}
// Spark 4.0.1 v2Commands.scala:410-467. The source self-types compose on
// one AnalysisOnlyCommand GC root; no execution/analyzer implementation is imported.
class V2CreateTableAsSelectPlan : public AnalysisOnlyCommand, public V2CreateTablePlan, public CTEInChildrenMarker {
protected:
    using Properties = TableSpecBase::Properties;
    using StoredPlans = std::vector<cppgc::Member<const LogicalPlan>>;
    using StoredTransforms = std::vector<cppgc::Member<const connector::Transform>>;
    using Fields = PlanningFields<StoredPlans, StoredTransforms, v2_create_detail::SpecMembers, Properties, bool, bool,
        std::optional<QualifiedNative<PlanSchema>>, std::optional<bool>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    static GCArgs prepare_parts(PlanningOwnerAccess &access, Ptr name, Transforms partitioning, Ptr query,
            TableSpecification specification, Properties write_options, bool flag, bool analyzed) {
        if (!name || !query) throw std::invalid_argument("V2 CTAS requires name and query plans");
        StoredTransforms transforms;
        for (const auto &transform : partitioning) {
            if (!transform) throw std::invalid_argument("V2 CTAS requires Transform entries");
            transforms.push_back(access.member(transform));
        }
        return {capture_origin(), Fields(std::make_tuple(StoredPlans{access.member(name), access.member(query)}, std::move(transforms),
            v2_create_detail::store_spec(access, std::move(specification)), std::move(write_options), flag, analyzed,
            std::optional<QualifiedNative<PlanSchema>>{}, std::optional<bool>{}))};
    }
    V2CreateTableAsSelectPlan(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AnalysisOnlyCommand(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    bool existence_flag() const { return fields_.get<4>(); }
    virtual std::string flag_name() const = 0;
    virtual Ptr rebuild(Ptr name, Transforms partitioning, Ptr query, TableSpecification specification,
        Properties write_options, bool flag, bool analyzed) const = 0;
public:
    Ptr name() const override { return children_to_analyze()[0]; }
    Ptr query() const { return children_to_analyze()[1]; }
    Transforms partitioning() const override { auto access = CurrentAccess::get(); return FieldRead<StoredTransforms>::read(access, fields_.get<1>()); }
    TableSpecification table_spec() const { auto access = CurrentAccess::get(); return v2_create_detail::read_spec(access, fields_.get<2>()); }
    const Properties &write_options() const { return fields_.get<3>(); }
    bool is_analyzed() const override { return fields_.get<5>(); }
    PlanningChildrenView<const LogicalPlan> children_to_analyze() const override { return this->member_view(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { AnalysisOnlyCommand::Trace(visitor); fields_.Trace(visitor); }
    Columns columns() const override {
        auto access = CurrentAccess::get(); Columns columns;
        for (const auto &field : query()->schema().fields) {
            std::optional<std::string> comment;
            if (field.metadata.contains("comment") && !std::holds_alternative<std::monostate>(field.metadata.entries().at("comment").value)) comment = field.metadata.get<std::string>("comment");
            columns.push_back(NodeFactory<ColumnDefinition>::make(access, field.name, AnnotatedType(field.data_type, field.type_annotations), field.nullable,
                std::move(comment), PlanningBorrow<const DefaultValueExpression>{}, std::optional<std::string>{}, std::shared_ptr<const IdentityColumnSpec>{}, field.metadata));
        }
        return columns;
    }
    PlanSchema table_schema() const override {
        auto &cached = fields_.get<6>();
        if (!cached) cached.emplace(qualify_native(query()->schema()));
        return cached->get();
    }
    bool resolved() const override {
        auto &cached = fields_.get<7>();
        if (!cached) {
            if (!children_resolved()) { cached = false; return false; }
            std::set<std::vector<std::string>> references;
            for (const auto &transform : partitioning()) v2_ctas_detail::collect_references(transform, references);
            for (const auto &path : references) if (!v2_ctas_detail::find_nested_field(query()->schema(), path)) { cached = false; return false; }
            cached = true;
        }
        return *cached;
    }
    Ptr with_partitioning(Transforms rewritten) const override { return rebuild(name(), std::move(rewritten), query(), table_spec(), write_options(), existence_flag(), is_analyzed()); }
    Ptr with_name_and_query(Ptr name, Ptr query) const { return rebuild(std::move(name), partitioning(), std::move(query), table_spec(), write_options(), existence_flag(), is_analyzed()); }
    Ptr with_cte_defs(const WithCTE::Definitions &definitions) const override {
        auto access = CurrentAccess::get(); return with_name_and_query(name(), NodeFactory<WithCTE>::make(access, query(), definitions));
    }
    Ptr mark_as_analyzed(const AnalysisContext &) const override { return rebuild(name(), partitioning(), query(), table_spec(), write_options(), existence_flag(), true); }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override {
        return name()->as_code() + ',' + transforms_text() + ',' + query()->as_code() + ',' + v2_create_detail::spec_code(table_spec(), true) + ',' +
            table_specification_detail::properties_json(write_options()) + ',' + (existence_flag() ? "true" : "false") + ',' + (is_analyzed() ? "true" : "false");
    }
    JsonFields json_fields() const override {
        return {{"name", name()->to_json()}, {"partitioning", transforms_text()}, {"query", query()->to_json()}, {"tableSpec", v2_create_detail::spec_code(table_spec(), false)},
            {"writeOptions", table_specification_detail::properties_json(write_options())}, {flag_name(), existence_flag() ? "true" : "false"}, {"isAnalyzed", is_analyzed() ? "true" : "false"}};
    }
protected:
    Expressions expression_arguments() const override { const auto specification = table_spec(); return specification.index() == 1 ? Expressions{std::get<1>(specification)} : Expressions{}; }
    Ptr copy_with_children(Children children) const override {
        if (is_analyzed()) {
            // Source clone calls Product makeCopy directly. Native TreeNode
            // clone routes its empty current-child list here; retain hidden
            // Product plans while the generic wrapper preserves Origin/tags.
            if (!children.empty()) throw std::logic_error("V2 CTAS children cannot be replaced after analysis");
            return rebuild(name(), partitioning(), query(), table_spec(), write_options(), existence_flag(), true);
        }
        if (children.size() != 2) throw std::invalid_argument("_LEGACY_ERROR_TEMP_3218: Must be 2 children");
        return with_name_and_query(children[0], children[1]);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        auto specification = table_spec();
        if (specification.index() == 0) {
            if (!expressions.empty()) throw std::invalid_argument("V2 CTAS expression arity");
        } else {
            if (expressions.size() != 1) throw std::invalid_argument("V2 CTAS expression arity");
            const auto replacement = CurrentAccess::get().cast<const UnresolvedTableSpec>(expressions[0]);
            if (!replacement) throw std::invalid_argument("V2 CTAS requires UnresolvedTableSpec expression");
            specification = replacement;
        }
        return rebuild(name(), partitioning(), query(), std::move(specification), write_options(), existence_flag(), is_analyzed());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const V2CreateTableAsSelectPlan &>(plan);
        const auto a = partitioning(), b = other.partitioning();
        if (a.size() != b.size() || existence_flag() != other.existence_flag() || is_analyzed() != other.is_analyzed() || write_options() != other.write_options() ||
            !v2_create_detail::same_spec(table_spec(), other.table_spec()) || !name()->fast_equals(*other.name()) || !query()->fast_equals(*other.query())) return false;
        for (size_t i = 0; i < a.size(); ++i) if (!a[i]->equals(*b[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = name()->hash_code() * 31 + query()->hash_code();
        hash = hash * 31 + v2_create_detail::spec_hash(table_spec()); hash = hash * 31 + size_t(existence_flag()); hash = hash * 31 + size_t(is_analyzed());
        for (const auto &entry : write_options()) { hash = hash * 31 + std::hash<std::string>{}(entry.first); hash = hash * 31 + std::hash<std::string>{}(entry.second); }
        for (const auto &transform : partitioning()) hash = hash * 31 + transform->hash_code();
        return hash;
    }
private:
    std::string transforms_text() const { std::string text = "["; for (const auto &transform : partitioning()) { if (text.size() > 1) text += ','; text += quote_json(transform->describe()); } return text + ']'; }
    mutable Fields fields_;
};

class CreateTableAsSelect final : public V2CreateTableAsSelectPlan {
    friend struct NodeFactory<CreateTableAsSelect>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr name, Transforms partitioning, Ptr query, TableSpecification specification,
            Properties write_options, bool ignore_if_exists, bool analyzed = false) {
        return prepare_parts(access, std::move(name), std::move(partitioning), std::move(query), std::move(specification), std::move(write_options), ignore_if_exists, analyzed);
    }
public:
    CreateTableAsSelect(PlanningOwnerAccess &access, GCArgs &&args) noexcept : V2CreateTableAsSelectPlan(access, std::move(args)) {}
    bool ignore_if_exists() const { return existence_flag(); }
    std::string node_name() const override { return "CreateTableAsSelect"; }
protected:
    std::string flag_name() const override { return "ignoreIfExists"; }
    Ptr rebuild(Ptr name, Transforms partitioning, Ptr query, TableSpecification specification, Properties write_options, bool flag, bool analyzed) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<CreateTableAsSelect>::make(access, std::move(name), std::move(partitioning), std::move(query), std::move(specification), std::move(write_options), flag, analyzed);
    }
};

class ReplaceTableAsSelect final : public V2CreateTableAsSelectPlan {
    friend struct NodeFactory<ReplaceTableAsSelect>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr name, Transforms partitioning, Ptr query, TableSpecification specification,
            Properties write_options, bool or_create, bool analyzed = false) {
        return prepare_parts(access, std::move(name), std::move(partitioning), std::move(query), std::move(specification), std::move(write_options), or_create, analyzed);
    }
public:
    ReplaceTableAsSelect(PlanningOwnerAccess &access, GCArgs &&args) noexcept : V2CreateTableAsSelectPlan(access, std::move(args)) {}
    bool or_create() const { return existence_flag(); }
    std::string node_name() const override { return "ReplaceTableAsSelect"; }
protected:
    std::string flag_name() const override { return "orCreate"; }
    Ptr rebuild(Ptr name, Transforms partitioning, Ptr query, TableSpecification specification, Properties write_options, bool flag, bool analyzed) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<ReplaceTableAsSelect>::make(access, std::move(name), std::move(partitioning), std::move(query), std::move(specification), std::move(write_options), flag, analyzed);
    }
};
} // namespace lemo::catalyst
