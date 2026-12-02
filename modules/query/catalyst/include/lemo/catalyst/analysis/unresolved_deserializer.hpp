// Apache Spark 4.0.1 unresolved.scala:1014–1031; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/expressions/non_sql_expression.hpp"
#include "lemo/catalyst/expressions/unevaluable.hpp"
namespace lemo::catalyst {
class UnresolvedDeserializer final : public NonSQLExpression<UnevaluableExpression<UnaryExpression>> {
    using Base = NonSQLExpression<UnevaluableExpression<UnaryExpression>>;
    using Attributes = std::vector<AttributePtr>;
    using Stored = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; std::tuple<Stored> fields; };
    friend struct NodeFactory<UnresolvedDeserializer>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr deserializer, Attributes attributes = {}) {
        Stored stored;
        for (auto attribute : attributes) {
            if (!attribute || !attribute->resolved()) throw std::invalid_argument("Input attributes must all be resolved.");
            stored.push_back(access.member(attribute));
        }
        return {capture_origin(), UnaryLike<Expression>::prepare_children(access, {std::move(deserializer)}), {std::move(stored)}};
    }
public:
    UnresolvedDeserializer(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr deserializer() const { return child(); }
    Attributes input_attributes() const { auto access = CurrentAccess::get(); return FieldRead<Stored>::read(access, fields_.get<0>()); }
    bool resolved() const override { return false; }
    duckdb::LogicalType data_type() const override { throw std::logic_error("unresolved deserializer: dataType"); }
    bool nullable() const override { throw std::logic_error("unresolved deserializer: nullable"); }
    std::string node_name() const override { return "UnresolvedDeserializer"; }
    std::string arg_string(int32_t limit) const override { return child()->simple_string(limit); }
    std::string code_arguments() const override { return child()->as_code() + ',' + inputs_text(false); }
    JsonFields json_fields() const override { return {{"deserializer", child()->to_json()}, {"inputAttributes", inputs_text(true)}}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
    Ptr clone() const override {
        return CurrentOrigin::with_origin(origin(), [&]() -> Ptr {
            auto access = CurrentAccess::get(); auto attributes = input_attributes();
            for (auto &attribute : attributes) if (attribute->fast_equals(*child())) attribute = access.cast<const Attribute>(attribute->clone());
            const auto result = NodeFactory<UnresolvedDeserializer>::make(access, child()->clone(), std::move(attributes));
            result->copy_tags_from(*this); return result;
        });
    }
protected:
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("UnresolvedDeserializer requires one child");
        auto access = CurrentAccess::get(); return NodeFactory<UnresolvedDeserializer>::make(access, children.front(), input_attributes());
    }
    bool same_parameters(const Expression &expression) const override {
        const auto &other = static_cast<const UnresolvedDeserializer &>(expression); const auto left = input_attributes(), right = other.input_attributes();
        if (left.size() != right.size()) return false;
        for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { size_t hash = 0; for (auto attribute : input_attributes()) hash = hash * 31U + attribute->hash_code(); return hash; }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UNRESOLVED_DESERIALIZER}; }
private:
    std::string inputs_text(bool json) const { std::string text = "["; for (auto attribute : input_attributes()) { if (text.size() > 1) text += ','; text += json ? attribute->to_json() : attribute->as_code(); } return text + ']'; }
    PlanningFields<Stored> fields_;
};
} // namespace lemo::catalyst
