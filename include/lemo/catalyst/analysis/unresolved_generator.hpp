// Apache Spark 4.0.1 unresolved.scala:306-325, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache 2.0.
#pragma once
#include "lemo/catalyst/expressions/unevaluable.hpp"
#include "lemo/catalyst/function_identifier.hpp"
namespace lemo::catalyst {
class UnresolvedGenerator final : public FoldableUnevaluableExpression<Generator> {
    using Base = FoldableUnevaluableExpression<Generator>;
    using Fields = PlanningFields<std::string, std::optional<std::string>, std::optional<std::string>,
        std::vector<cppgc::Member<const Expression>>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct NodeFactory<UnresolvedGenerator>;
    static GCArgs prepare(PlanningOwnerAccess &access, FunctionIdentifier name, Children arguments) {
        auto origin = capture_origin();
        std::vector<cppgc::Member<const Expression>> stored;
        for (auto argument : arguments) {
            if (!argument) throw std::invalid_argument("null unresolved generator argument");
            stored.push_back(access.member(argument));
        }
        return {std::move(origin), Fields({std::move(name.func_name), std::move(name.database),
            std::move(name.catalog), std::move(stored)})};
    }
public:
    UnresolvedGenerator(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    FunctionIdentifier name() const { return FunctionIdentifier(fields_.get<0>(), fields_.get<1>(), fields_.get<2>()); }
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<3>()); }
    bool resolved() const override { return false; }
    duckdb::LogicalType element_schema() const override { throw std::logic_error("unresolved generator: elementTypes"); }
    TypeAnnotationsPtr element_schema_annotations() const override { throw std::logic_error("unresolved generator: elementTypes"); }
    duckdb::LogicalType data_type() const override { throw std::logic_error("unresolved generator: dataType"); }
    bool foldable() const override { throw std::logic_error("unresolved generator: foldable"); }
    bool nullable() const override { throw std::logic_error("unresolved generator: nullable"); }
    std::string pretty_name() const override { return name().unquoted_string(); }
    std::string node_name() const override { return "UnresolvedGenerator"; }
    std::string simple_string(size_t fields = 25) const override { return "'" + arg_string(fields); }
    std::string arg_string(size_t fields) const override {
        std::string result = name().to_string() + '(';
        bool first = true;
        for (auto argument : children()) {
            if (!first) result += ", ";
            result += argument->simple_string(fields);
            first = false;
        }
        return result + ')';
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"name", quote_json(name().to_string())}}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
protected:
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<UnresolvedGenerator>::make(access, name(), std::move(children));
    }
    bool same_parameters(const Expression &expression) const override { return name() == static_cast<const UnresolvedGenerator &>(expression).name(); }
    size_t parameter_hash() const override { return std::hash<std::string>{}(name().quoted_string()); }
private:
    const Fields fields_;
};
} // namespace lemo::catalyst
