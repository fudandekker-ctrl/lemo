// Spark 4.0.1 v2AlterTableCommands.scala:105–163/201–285; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/plans/logical/v2_alter_table_commands.hpp"
#include "lemo/catalyst/plans/logical/qualified_column_type.hpp"
#include "lemo/catalyst/catalog/cluster_by_spec.hpp"
namespace lemo::catalyst {
namespace v2_column_description {
inline std::string optional_text(const std::optional<std::string> &text) { return text ? AnyTreeNode::quote_json(*text) : "null"; }
inline std::string type_text(const std::optional<QualifiedNative<AnnotatedType>> &type) {
    return type ? "{\"type\":" + AnyTreeNode::quote_json(type->get().native_type.ToString()) + ",\"annotations\":" + object_plan_description::annotations_text(type->get().annotations) + '}' : "null";
}
inline void require_no_unqualified_interval(const duckdb::LogicalType &type) {
    using I = duckdb::LogicalTypeId;
    if (type.id() == I::INTERVAL) throw UnsupportedMetadataOperation("native INTERVAL does not distinguish Spark calendar and ANSI interval schema domains");
    if (duckdb::StructType::IsStruct(type)) { for (const auto &field : duckdb::StructType::GetChildTypes(type)) require_no_unqualified_interval(field.second); }
    else if (type.id() == I::LIST || type.id() == I::ARRAY) require_no_unqualified_interval(type.id() == I::LIST ? duckdb::ListType::GetChildType(type) : duckdb::ArrayType::GetChildType(type));
    else if (type.id() == I::MAP) { require_no_unqualified_interval(duckdb::MapType::KeyType(type)); require_no_unqualified_interval(duckdb::MapType::ValueType(type)); }
}
inline TableChange::StringArray::Ptr column_array(PlanningOwnerAccess &access, const std::vector<std::string> &names) {
    std::vector<std::optional<std::string>> values; for (const auto &name : names) values.emplace_back(name); return NodeFactory<TableChange::StringArray>::make(access, std::move(values));
}
}
class AddColumns final : public AlterTableCommand {
    using Stored = std::vector<cppgc::Member<const QualifiedColType>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<Stored, std::optional<bool>> fields; }; friend struct NodeFactory<AddColumns>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr table, std::vector<PlanningBorrow<const QualifiedColType>> columns) {
        Stored stored;
        for (auto column : columns) { if (!column) throw std::invalid_argument("null ADD COLUMN metadata"); v2_column_description::require_no_unqualified_interval(column->data_type().native_type); stored.push_back(access.member(column)); }
        return {capture_origin(), UnaryLike<Command>::prepare_children(access, {std::move(table)}), {std::move(stored), std::nullopt}};
    }
public:
    AddColumns(PlanningOwnerAccess &access, GCArgs &&args) noexcept : AlterTableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    auto columns_to_add() const { return member_view(fields_.get<0>()); }
    bool resolved() const override {
        auto &cached = fields_.get<1>(); if (!cached) { const auto values = columns_to_add(); const bool value = table()->resolved() && std::all_of(values.begin(), values.end(), [](auto col) { return col->resolved(); }); if (!cached) cached.emplace(value); } return *cached;
    }
    Changes changes() const override { return changes_with_analyzer({}); }
    Changes changes_with_analyzer(PlanningBorrow<const DefaultColumnAnalysisDescription> analyzer) const {
        auto access = CurrentAccess::get(); Changes result;
        for (auto column : columns_to_add()) {
            if (column->path() && !column->path()->resolved()) throw std::invalid_argument("FieldName should be resolved before it's converted to TableChange.");
            if (column->position() && !column->position()->resolved()) throw std::invalid_argument("FieldPosition should be resolved before it's converted to TableChange.");
            result.push_back(TableChange::add_column(access, v2_column_description::column_array(access, column->name()), column->data_type(), column->nullable(), column->comment(),
                column->position() ? column->position()->position() : TableChange::ColumnPosition::Ptr{}, column->get_v2_default(analyzer)));
        }
        return result;
    }
    std::string node_name() const override { return "AddColumns"; }
    std::string arg_string(int32_t) const override { return columns_text(); }
    std::string code_arguments() const override { return table()->as_code() + ',' + columns_text(); }
    JsonFields json_fields() const override { return {{"table", table()->to_json()}, {"columnsToAdd", columns_text()}}; }
    void Trace(cppgc::Visitor *visitor) const override { AlterTableCommand::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { if (children.size() != 1) throw std::invalid_argument("AddColumns requires table child"); auto access = CurrentAccess::get(); return NodeFactory<AddColumns>::make(access, children[0], columns_to_add().to_vector()); }
    Ptr copy_with_expressions(Expressions expressions) const override { if (!expressions.empty()) throw std::invalid_argument("QualifiedColType is a plain Product, not a QueryPlan expression"); return copy_with_children({table()}); }
    bool same_parameters(const LogicalPlan &plan) const override { const auto lhs = columns_to_add(), rhs = static_cast<const AddColumns &>(plan).columns_to_add(); if (lhs.size() != rhs.size()) return false; for (size_t i = 0; i < lhs.size(); ++i) if (!lhs[i]->equals(*rhs[i])) return false; return true; }
    size_t parameter_hash() const override { size_t hash = 0; for (auto col : columns_to_add()) hash = hash * 31U + col->hash_code(); return hash; }
private:
    std::string columns_text() const { std::string text = "["; for (auto col : columns_to_add()) { if (text.size() > 1) text += ','; text += col->as_code(); } return text + ']'; }
    mutable PlanningFields<Stored, std::optional<bool>> fields_;
};
class ReplaceColumns final : public AlterTableCommand {
    using Stored = std::vector<cppgc::Member<const QualifiedColType>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<Stored, std::optional<bool>> fields; }; friend struct NodeFactory<ReplaceColumns>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr table, std::vector<PlanningBorrow<const QualifiedColType>> columns) {
        Stored stored;
        for (auto column : columns) { if (!column) throw std::invalid_argument("null REPLACE COLUMN metadata"); v2_column_description::require_no_unqualified_interval(column->data_type().native_type); stored.push_back(access.member(column)); }
        return {capture_origin(), UnaryLike<Command>::prepare_children(access, {std::move(table)}), {std::move(stored), std::nullopt}};
    }
public:
    ReplaceColumns(PlanningOwnerAccess &access, GCArgs &&args) noexcept : AlterTableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    auto columns_to_add() const { return member_view(fields_.get<0>()); }
    bool resolved() const override {
        auto &cached = fields_.get<1>(); if (!cached) { const auto values = columns_to_add(); const bool value = table()->resolved() && std::all_of(values.begin(), values.end(), [](auto col) { return col->resolved(); }); if (!cached) cached.emplace(value); } return *cached;
    }
    Changes changes() const override { return changes_with_analyzer({}); }
    Changes changes_with_analyzer(PlanningBorrow<const DefaultColumnAnalysisDescription> analyzer) const {
        if (!table()->resolved()) throw std::invalid_argument("REPLACE COLUMNS requires resolved table");
        auto access = CurrentAccess::get(); Changes result;
        for (const auto &field : table()->schema().fields) result.push_back(TableChange::delete_column(access, v2_column_description::column_array(access, {field.name}), TableChangeBoolean::value_of(access, false)));
        for (auto column : columns_to_add()) {
            if (column->path() || column->position()) throw std::invalid_argument("REPLACE COLUMNS requires top-level columns without positions");
            result.push_back(TableChange::add_column(access, v2_column_description::column_array(access, column->name()), column->data_type(), column->nullable(), column->comment(), {}, column->get_v2_default(analyzer)));
        }
        return result;
    }
    std::string node_name() const override { return "ReplaceColumns"; }
    std::string arg_string(int32_t) const override { return columns_text(); }
    std::string code_arguments() const override { return table()->as_code() + ',' + columns_text(); }
    JsonFields json_fields() const override { return {{"table", table()->to_json()}, {"columnsToAdd", columns_text()}}; }
    void Trace(cppgc::Visitor *visitor) const override { AlterTableCommand::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { if (children.size() != 1) throw std::invalid_argument("ReplaceColumns requires table child"); auto access = CurrentAccess::get(); return NodeFactory<ReplaceColumns>::make(access, children[0], columns_to_add().to_vector()); }
    Ptr copy_with_expressions(Expressions expressions) const override { if (!expressions.empty()) throw std::invalid_argument("QualifiedColType is a plain Product, not a QueryPlan expression"); return copy_with_children({table()}); }
    bool same_parameters(const LogicalPlan &plan) const override { const auto lhs = columns_to_add(), rhs = static_cast<const ReplaceColumns &>(plan).columns_to_add(); if (lhs.size() != rhs.size()) return false; for (size_t i = 0; i < lhs.size(); ++i) if (!lhs[i]->equals(*rhs[i])) return false; return true; }
    size_t parameter_hash() const override { size_t hash = 0; for (auto col : columns_to_add()) hash = hash * 31U + col->hash_code(); return hash; }
private:
    std::string columns_text() const { std::string text = "["; for (auto col : columns_to_add()) { if (text.size() > 1) text += ','; text += col->as_code(); } return text + ']'; }
    mutable PlanningFields<Stored, std::optional<bool>> fields_;
};
class AlterColumnSpec final : public UnevaluableExpression<Expression> {
    using Base = UnevaluableExpression<Expression>;
    using Fields = PlanningFields<cppgc::Member<const FieldName>, std::optional<QualifiedNative<AnnotatedType>>, std::optional<bool>, std::optional<std::string>, cppgc::Member<const FieldPosition>, std::optional<std::string>, std::vector<cppgc::Member<const Expression>>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; }; friend struct NodeFactory<AlterColumnSpec>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const FieldName> column, std::optional<AnnotatedType> type, std::optional<bool> nullable, std::optional<std::string> comment,
            PlanningBorrow<const FieldPosition> position, std::optional<std::string> default_sql) {
        if (!column) throw std::invalid_argument("AlterColumnSpec requires column");
        std::optional<QualifiedNative<AnnotatedType>> stored_type; if (type) stored_type.emplace(qualify_native(std::move(*type)));
        std::vector<cppgc::Member<const Expression>> children{access.member(column)}; if (position) children.push_back(access.member(position));
        return {capture_origin(), Fields({access.member(column), std::move(stored_type), nullable, std::move(comment), access.member(position), std::move(default_sql), std::move(children)})};
    }
public:
    AlterColumnSpec(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Base(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    auto column() const { return CurrentAccess::get().local(fields_.get<0>()); }
    std::optional<AnnotatedType> new_data_type() const { return fields_.get<1>() ? std::optional<AnnotatedType>(fields_.get<1>()->get()) : std::nullopt; }
    std::optional<bool> new_nullability() const { return fields_.get<2>(); }
    const std::optional<std::string> &new_comment() const { return fields_.get<3>(); }
    auto new_position() const { return CurrentAccess::get().local(fields_.get<4>()); }
    const std::optional<std::string> &new_default_expression() const { return fields_.get<5>(); }
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<6>()); }
    duckdb::LogicalType data_type() const override { throw std::logic_error("unresolved AlterColumnSpec: dataType"); }
    bool nullable() const override { return false; }
    std::string node_name() const override { return "AlterColumnSpec"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return column()->as_code() + ',' + v2_column_description::type_text(fields_.get<1>()) + ',' + optional_boolean_text() + ',' + v2_column_description::optional_text(new_comment()) + ',' + (new_position() ? new_position()->as_code() : "null") + ',' + v2_column_description::optional_text(new_default_expression()); }
    JsonFields json_fields() const override { return {{"column", column()->to_json()}, {"newDataType", v2_column_description::type_text(fields_.get<1>())}, {"newNullability", optional_boolean_text()}, {"newComment", v2_column_description::optional_text(new_comment())}, {"newPosition", new_position() ? new_position()->to_json() : "null"}, {"newDefaultExpression", v2_column_description::optional_text(new_default_expression())}}; }
    Ptr clone() const override {
        return CurrentOrigin::with_origin(origin(), [&]() -> Ptr {
            auto access = CurrentAccess::get();
            const auto result = NodeFactory<AlterColumnSpec>::make(access, access.cast<const FieldName>(column()->clone()), new_data_type(), new_nullability(), new_comment(),
                new_position() ? access.cast<const FieldPosition>(new_position()->clone()) : PlanningBorrow<const FieldPosition>{}, new_default_expression());
            result->copy_tags_from(*this); return result;
        });
    }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
protected:
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1 + static_cast<size_t>(bool(new_position()))) throw std::invalid_argument("AlterColumnSpec child arity");
        auto access = CurrentAccess::get(); const auto col = access.cast<const FieldName>(children[0]); if (!col) throw std::invalid_argument("AlterColumnSpec requires FieldName child");
        // Source withNewChildrenInternal intentionally changes only column.
        return NodeFactory<AlterColumnSpec>::make(access, col, new_data_type(), new_nullability(), new_comment(), new_position(), new_default_expression());
    }
    bool same_parameters(const Expression &e) const override {
        const auto &other = static_cast<const AlterColumnSpec &>(e);
        const auto l = new_data_type(), r = other.new_data_type();
        return l.has_value() == r.has_value() && (!l || *l == *r) && new_nullability() == other.new_nullability() && new_comment() == other.new_comment() && new_default_expression() == other.new_default_expression();
    }
    size_t parameter_hash() const override {
        size_t hash = new_data_type() ? new_data_type()->native_type.Hash() ^ type_annotations_hash(new_data_type()->annotations) : 0;
        hash = hash * 31U + (new_nullability() ? (*new_nullability() ? 2 : 1) : 0); hash = hash * 31U + (new_comment() ? std::hash<std::string>{}(*new_comment()) + 1U : 0U);
        return hash * 31U + (new_default_expression() ? std::hash<std::string>{}(*new_default_expression()) + 1U : 0U);
    }
private:
    std::string optional_boolean_text() const { return new_nullability() ? (*new_nullability() ? "true" : "false") : "null"; }
    Fields fields_;
};
class AlterColumns final : public AlterTableCommand {
    using Stored = std::vector<cppgc::Member<const AlterColumnSpec>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<Stored> fields; }; friend struct NodeFactory<AlterColumns>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr table, std::vector<PlanningBorrow<const AlterColumnSpec>> specs) {
        Stored values; for (auto spec : specs) { if (!spec) throw std::invalid_argument("null AlterColumnSpec"); values.push_back(access.member(spec)); }
        return {capture_origin(), UnaryLike<Command>::prepare_children(access, {std::move(table)}), {std::move(values)}};
    }
public:
    AlterColumns(PlanningOwnerAccess &access, GCArgs &&args) noexcept : AlterTableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    auto specs() const { return member_view(fields_.get<0>()); }
    Changes changes() const override { return changes_with_analyzer({}); }
    Changes changes_with_analyzer(PlanningBorrow<const DefaultColumnAnalysisDescription> analyzer) const {
        auto access = CurrentAccess::get(); Changes result;
        for (auto spec : specs()) {
            const auto column = spec->column(); if (!column->resolved()) throw std::invalid_argument("FieldName should be resolved before it's converted to TableChange.");
            const auto names = v2_column_description::column_array(access, column->name());
            if (const auto type = spec->new_data_type()) result.push_back(TableChange::update_column_type(access, names, *type));
            if (const auto nullable = spec->new_nullability()) result.push_back(TableChange::update_column_nullability(access, names, *nullable));
            if (const auto comment = spec->new_comment()) result.push_back(TableChange::update_column_comment(access, names, *comment));
            if (const auto position = spec->new_position()) {
                if (!position->resolved()) throw std::invalid_argument("FieldPosition should be resolved before it's converted to TableChange.");
                result.push_back(TableChange::update_column_position(access, names, position->position()));
            }
            if (const auto sql = spec->new_default_expression()) {
                if (!sql->empty()) {
                    if (!analyzer) throw UnsupportedMetadataOperation("native default-column analysis provider is unavailable");
                    auto type = spec->new_data_type();
                    if (!type) { const auto resolved = access.cast<const ResolvedFieldName>(column); if (!resolved) throw std::invalid_argument("ALTER COLUMN default requires ResolvedFieldName type"); type.emplace(resolved->field().data_type, resolved->field().type_annotations); }
                    const auto analyzed = analyzer->analyze(column->name().back(), *type, *sql, "ALTER TABLE ALTER COLUMN");
                    if (!analyzed) throw std::invalid_argument("native default analyzer returned no expression");
                }
                result.push_back(TableChange::update_column_default_value(access, names, *sql));
            }
        }
        return result;
    }
    std::string node_name() const override { return "AlterColumns"; }
    std::string arg_string(int32_t) const override { return specs_text(false); }
    std::string code_arguments() const override { return table()->as_code() + ',' + specs_text(false); }
    JsonFields json_fields() const override { return {{"table", table()->to_json()}, {"specs", specs_text(true)}}; }
    void Trace(cppgc::Visitor *visitor) const override { AlterTableCommand::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { const auto values = specs(); return {values.begin(), values.end()}; }
    Ptr copy_with_children(Children children) const override { if (children.size() != 1) throw std::invalid_argument("AlterColumns requires table child"); auto access = CurrentAccess::get(); return NodeFactory<AlterColumns>::make(access, children[0], specs().to_vector()); }
    Ptr copy_with_expressions(Expressions expressions) const override { auto access = CurrentAccess::get(); std::vector<PlanningBorrow<const AlterColumnSpec>> values; for (auto e : expressions) { auto spec = access.cast<const AlterColumnSpec>(e); if (!spec) throw std::invalid_argument("AlterColumns requires AlterColumnSpec expressions"); values.push_back(spec); } return NodeFactory<AlterColumns>::make(access, table(), std::move(values)); }
    bool same_parameters(const LogicalPlan &plan) const override { const auto lhs = specs(), rhs = static_cast<const AlterColumns &>(plan).specs(); if (lhs.size() != rhs.size()) return false; for (size_t i = 0; i < lhs.size(); ++i) if (!lhs[i]->fast_equals(*rhs[i])) return false; return true; }
    size_t parameter_hash() const override { size_t hash = 0; for (auto spec : specs()) hash = hash * 31U + spec->hash_code(); return hash; }
private:
    std::string specs_text(bool json) const { std::string text = "["; for (auto spec : specs()) { if (text.size() > 1) text += ','; text += json ? spec->to_json() : spec->as_code(); } return text + ']'; }
    PlanningFields<Stored> fields_;
};
class AlterTableClusterBy final : public AlterTableCommand {
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<cppgc::Member<const ClusterBySpec>> fields; }; friend struct NodeFactory<AlterTableClusterBy>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr table, ClusterBySpec::Ptr spec = {}) { return {capture_origin(), UnaryLike<Command>::prepare_children(access, {std::move(table)}), {access.member(spec)}}; }
public:
    AlterTableClusterBy(PlanningOwnerAccess &access, GCArgs &&args) noexcept : AlterTableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    ClusterBySpec::Ptr cluster_by_spec() const { return CurrentAccess::get().local(fields_.get<0>()); }
    Changes changes() const override { auto access = CurrentAccess::get(); std::vector<PlanningBorrow<const connector::NamedReference>> values; if (cluster_by_spec()) values = cluster_by_spec()->column_names().to_vector(); return {TableChange::cluster_by(access, NodeFactory<TableChange::NamedReferenceArray>::make(access, std::move(values)))}; }
    std::string node_name() const override { return "AlterTableClusterBy"; }
    std::string arg_string(int32_t) const override { return cluster_text(); }
    std::string code_arguments() const override { return table()->as_code() + ',' + cluster_text(); }
    JsonFields json_fields() const override { return {{"table", table()->to_json()}, {"clusterBySpec", cluster_text()}}; }
    void Trace(cppgc::Visitor *visitor) const override { AlterTableCommand::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { if (children.size() != 1) throw std::invalid_argument("AlterTableClusterBy requires table child"); auto access = CurrentAccess::get(); return NodeFactory<AlterTableClusterBy>::make(access, children[0], cluster_by_spec()); }
    Ptr copy_with_expressions(Expressions expressions) const override { if (!expressions.empty()) throw std::invalid_argument("ClusterBySpec is not a Catalyst expression"); return copy_with_children({table()}); }
    bool same_parameters(const LogicalPlan &plan) const override { const auto other = static_cast<const AlterTableClusterBy &>(plan).cluster_by_spec(); return bool(cluster_by_spec()) == bool(other) && (!other || cluster_by_spec()->equals(*other)); }
    size_t parameter_hash() const override { return cluster_by_spec() ? cluster_by_spec()->hash_code() + 1U : 0U; }
private:
    std::string cluster_text() const { return cluster_by_spec() ? "{\"columnNames\":" + cluster_by_spec()->to_json() + '}' : "null"; }
    PlanningFields<cppgc::Member<const ClusterBySpec>> fields_;
};
} // namespace lemo::catalyst
