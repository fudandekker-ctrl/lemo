// Apache Spark 4.0.1 expressions/objects/objects.scala (Apache-2.0),
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/expressions/non_sql_expression.hpp"
#include <atomic>
#include <limits>

namespace lemo::catalyst {
// Object encoder lambda identity, distinct from SQL NamedLambdaVariable.
// Interpreted JVM row access/code generation are deliberately not ported here.
class LambdaVariable final : public NonSQLExpression<LeafExpression> {
    using Fields = PlanningFields<std::string, QualifiedNative<AnnotatedType>, bool, int64_t>;
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<LambdaVariable>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string name, AnnotatedType type,
            bool nullable, std::optional<int64_t> id = {}) {
        static std::atomic<int64_t> next{0};
        int64_t identity;
        if (id) identity = *id;
        else {
            auto current = next.load();
            do {
                if (current == std::numeric_limits<int64_t>::max())
                    throw std::overflow_error("LambdaVariable ID exhausted");
            } while (!next.compare_exchange_weak(current, current + 1));
            identity = current + 1;
        }
        return {capture_origin(), LeafLike<Expression>::prepare_children(access, {}),
            Fields(std::make_tuple(std::move(name), qualify_native(std::move(type)), nullable, identity))};
    }
public:
    LambdaVariable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NonSQLExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &name() const { return fields_.get<0>(); }
    int64_t id() const { return fields_.get<3>(); }
    duckdb::LogicalType data_type() const override { return fields_.get<1>().get().native_type; }
    TypeAnnotationsPtr type_annotations() const override { return fields_.get<1>().get().annotations; }
    bool nullable() const override { return fields_.get<2>(); }
    PlanningBorrow<const LambdaVariable> with_id(int64_t id) const {
        auto access = CurrentAccess::get();
        return NodeFactory<LambdaVariable>::make(access, name(), fields_.get<1>().get(), nullable(), id);
    }
    std::string node_name() const override { return "LambdaVariable"; }
    std::string arg_string(int32_t) const override { return name() + ", " + std::to_string(id()); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *v) const override { NonSQLExpression::Trace(v); fields_.Trace(v); }
protected:
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("LambdaVariable has no children");
        return with_id(id());
    }
    bool same_parameters(const Expression &other) const override {
        const auto *variable = dynamic_cast<const LambdaVariable *>(&other);
        return variable && name() == variable->name() && id() == variable->id() &&
            nullable() == variable->nullable() && fields_.get<1>().get() == variable->fields_.get<1>().get();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(name()) ^
        std::hash<int64_t>{}(id()) ^ data_type().Hash() ^ type_annotations_hash(type_annotations()) ^ size_t(nullable()); }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::LAMBDA_VARIABLE}; }
private:
    const Fields fields_;
};

// Native planning forms of the two object-encoder collection nodes. They store
// source child order and type/nullability facts, but have no JVM collection
// class or C++ row evaluator. Unknown native execution remains rejected.
class MapObjects final : public NonSQLExpression<Expression> {
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>,
        std::optional<QualifiedNative<AnnotatedType>>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct NodeFactory<MapObjects>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const LambdaVariable> variable,
            Ptr function, Ptr input, std::optional<AnnotatedType> collection = {}) {
        if (!variable || !function || !input) throw std::invalid_argument("MapObjects requires three children");
        if (input->data_type().id() != duckdb::LogicalTypeId::LIST)
            throw std::invalid_argument("MapObjects native object conversion and fixed ARRAY require a qualified provider");
        std::optional<QualifiedNative<AnnotatedType>> stored;
        if (collection) stored.emplace(qualify_native(*collection));
        return {capture_origin(), Fields(std::make_tuple(std::vector<cppgc::Member<const Expression>>{
            access.member(Ptr(variable)), access.member(function), access.member(input)}, std::move(stored)))};
    }
public:
    MapObjects(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NonSQLExpression(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    Ptr lambda_function() const { return children()[1]; }
    Ptr input_data() const { return children()[2]; }
    bool has_custom_collection() const { return fields_.get<1>().has_value(); }
    bool nullable() const override { return input_data()->nullable(); }
    duckdb::LogicalType data_type() const override {
        return has_custom_collection() ? fields_.get<1>()->get().native_type : duckdb::LogicalType::LIST(lambda_function()->data_type());
    }
    TypeAnnotationsPtr type_annotations() const override {
        return has_custom_collection() ? fields_.get<1>()->get().annotations :
            TypeAnnotations::collection(data_type(), lambda_function()->nullable(), lambda_function()->type_annotations());
    }
    std::string node_name() const override { return "MapObjects"; }
    std::string arg_string(int32_t fields) const override { return lambda_function()->simple_string(fields) + ", " + input_data()->simple_string(fields); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *v) const override { NonSQLExpression::Trace(v); fields_.Trace(v); }
protected:
    Ptr copy_with_children(Children c) const override {
        auto access = CurrentAccess::get();
        if (c.size() != 3 || !access.cast<const LambdaVariable>(c[0]))
            throw std::invalid_argument("MapObjects requires a loop variable, function and input");
        std::optional<AnnotatedType> collection;
        if (has_custom_collection()) collection.emplace(fields_.get<1>()->get());
        return NodeFactory<MapObjects>::make(access, access.cast<const LambdaVariable>(c[0]), c[1], c[2], collection);
    }
    bool same_parameters(const Expression &other) const override {
        const auto *map = dynamic_cast<const MapObjects *>(&other);
        return map && has_custom_collection() == map->has_custom_collection() &&
            (!has_custom_collection() || fields_.get<1>()->get() == map->fields_.get<1>()->get());
    }
    size_t parameter_hash() const override { return has_custom_collection() ?
        fields_.get<1>()->get().native_type.Hash() ^ type_annotations_hash(fields_.get<1>()->get().annotations) : 0; }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::MAP_OBJECTS}; }
private:
    const Fields fields_;
};

class ExternalMapToCatalyst final : public NonSQLExpression<Expression> {
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct NodeFactory<ExternalMapToCatalyst>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const LambdaVariable> key,
            Ptr key_converter, PlanningBorrow<const LambdaVariable> value, Ptr value_converter, Ptr input) {
        if (!key || !key_converter || !value || !value_converter || !input)
            throw std::invalid_argument("ExternalMapToCatalyst requires five children");
        return {capture_origin(), Fields(std::make_tuple(std::vector<cppgc::Member<const Expression>>{
            access.member(Ptr(key)), access.member(key_converter), access.member(Ptr(value)),
            access.member(value_converter), access.member(input)}))};
    }
public:
    ExternalMapToCatalyst(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NonSQLExpression(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    Ptr key_converter() const { return children()[1]; }
    Ptr value_converter() const { return children()[3]; }
    Ptr input_data() const { return children()[4]; }
    bool nullable() const override { return input_data()->nullable(); }
    bool foldable() const override { return false; }
    bool stateful() const override { return true; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::MAP(key_converter()->data_type(), value_converter()->data_type()); }
    TypeAnnotationsPtr type_annotations() const override { return TypeAnnotations::map(data_type(),
        value_converter()->nullable(), key_converter()->type_annotations(), value_converter()->type_annotations()); }
    std::string node_name() const override { return "ExternalMapToCatalyst"; }
    std::string arg_string(int32_t fields) const override { return key_converter()->simple_string(fields) + ", " + value_converter()->simple_string(fields); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *v) const override { NonSQLExpression::Trace(v); fields_.Trace(v); }
protected:
    Ptr copy_with_children(Children c) const override {
        auto access = CurrentAccess::get();
        if (c.size() != 5 || !access.cast<const LambdaVariable>(c[0]) || !access.cast<const LambdaVariable>(c[2]))
            throw std::invalid_argument("ExternalMapToCatalyst requires two loop variables, converters and input");
        return NodeFactory<ExternalMapToCatalyst>::make(access, access.cast<const LambdaVariable>(c[0]), c[1],
            access.cast<const LambdaVariable>(c[2]), c[3], c[4]);
    }
    bool same_parameters(const Expression &other) const override { return dynamic_cast<const ExternalMapToCatalyst *>(&other); }
    size_t parameter_hash() const override { return 0; }
private:
    const Fields fields_;
};
// Only the optimizer-required Invoke identity. A native producer must supply
// its own complete binding and expression contract; this is not a JVM invoke.
class Invoke {
public:
    virtual ~Invoke() = default;
    virtual const std::string &function_name() const = 0;
};
} // namespace lemo::catalyst
