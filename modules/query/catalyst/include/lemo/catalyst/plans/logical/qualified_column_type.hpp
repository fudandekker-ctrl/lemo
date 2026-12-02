// Spark 4.0.1 statements.scala:130–158, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/analysis/field_name.hpp"
#include "lemo/catalyst/analysis/field_position.hpp"
#include "lemo/catalyst/plans/logical/map_partitions_description.hpp"
namespace lemo::catalyst {
// ResolveDefaultColumns' native consumer boundary. No SQL parser/evaluator is
// installed by LP descriptors. A missing analysis provider explicitly refuses.
class DefaultColumnAnalysisDescription : public execution::PlanningHeapObject {
protected: explicit DefaultColumnAnalysisDescription(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual Expression::Ptr analyze(const std::string &column, const AnnotatedType &, const std::string &sql, const std::string &statement) const = 0;
    virtual PlanningBorrow<const connector::Literal> evaluate_foldable(Expression::Ptr) const = 0;
};
class QualifiedColType final : public execution::PlanningHeapObject {
    using Fields = PlanningFields<cppgc::Member<const FieldName>, std::string, QualifiedNative<AnnotatedType>, bool, std::optional<std::string>, cppgc::Member<const FieldPosition>, std::optional<std::string>>;
    struct GCArgs { Fields fields; }; friend struct NodeFactory<QualifiedColType>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const FieldName> path, std::string name, AnnotatedType type, bool nullable,
            std::optional<std::string> comment, PlanningBorrow<const FieldPosition> position, std::optional<std::string> default_sql) {
        return {Fields({access.member(path), std::move(name), qualify_native(std::move(type)), nullable, std::move(comment), access.member(position), std::move(default_sql)})};
    }
public:
    QualifiedColType(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    auto path() const { return CurrentAccess::get().local(fields_.get<0>()); }
    const std::string &col_name() const { return fields_.get<1>(); }
    const AnnotatedType &data_type() const { return fields_.get<2>().get(); }
    bool nullable() const { return fields_.get<3>(); }
    const std::optional<std::string> &comment() const { return fields_.get<4>(); }
    auto position() const { return CurrentAccess::get().local(fields_.get<5>()); }
    const std::optional<std::string> &default_sql() const { return fields_.get<6>(); }
    std::vector<std::string> name() const { auto result = path() ? path()->name() : std::vector<std::string>{}; result.push_back(col_name()); return result; }
    bool resolved() const { return (!path() || path()->resolved()) && (!position() || position()->resolved()); }
    ColumnDefaultValue::Ptr get_v2_default(PlanningBorrow<const DefaultColumnAnalysisDescription> analyzer = {}) const {
        if (!default_sql()) return {};
        if (!analyzer) throw UnsupportedMetadataOperation("native default-column analysis/evaluation provider is unavailable");
        const auto expression = analyzer->analyze(col_name(), data_type(), *default_sql(), "ALTER TABLE");
        if (!expression || !expression->resolved() || !expression->foldable()) throw std::invalid_argument("The existence default value must be a simple SQL string that is resolved and foldable, but got: " + *default_sql());
        const auto literal = analyzer->evaluate_foldable(expression);
        if (!literal || !(literal->data_type() == data_type())) throw std::invalid_argument("native default literal type must match declared column type");
        auto access = CurrentAccess::get(); return NodeFactory<ColumnDefaultValue>::make(access, *default_sql(), literal);
    }
    bool equals(const QualifiedColType &other) const {
        const auto same_expression = [](const auto &a, const auto &b) { return bool(a) == bool(b) && (!a || a->fast_equals(*b)); };
        return same_expression(path(), other.path()) && col_name() == other.col_name() && data_type() == other.data_type() && nullable() == other.nullable() &&
            comment() == other.comment() && same_expression(position(), other.position()) && default_sql() == other.default_sql();
    }
    size_t hash_code() const {
        size_t hash = path() ? path()->hash_code() : 0;
        hash = hash * 31U + std::hash<std::string>{}(col_name()); hash = hash * 31U + data_type().native_type.Hash(); hash = hash * 31U + type_annotations_hash(data_type().annotations);
        hash = hash * 31U + nullable(); hash = hash * 31U + (comment() ? std::hash<std::string>{}(*comment()) + 1U : 0U); hash = hash * 31U + (position() ? position()->hash_code() : 0U);
        return hash * 31U + (default_sql() ? std::hash<std::string>{}(*default_sql()) + 1U : 0U);
    }
    std::string as_code() const {
        const auto text = [](const std::optional<std::string> &s) { return s ? AnyTreeNode::quote_json(*s) : "null"; };
        return "{\"path\":" + (path() ? path()->to_json() : "null") + ",\"colName\":" + AnyTreeNode::quote_json(col_name()) + ",\"dataType\":" + AnyTreeNode::quote_json(data_type().native_type.ToString()) +
            ",\"annotations\":" + object_plan_description::annotations_text(data_type().annotations) + ",\"nullable\":" + (nullable() ? "true" : "false") + ",\"comment\":" + text(comment()) +
            ",\"position\":" + (position() ? position()->to_json() : "null") + ",\"default\":" + text(default_sql()) + '}';
    }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private: Fields fields_;
};
} // namespace lemo::catalyst
