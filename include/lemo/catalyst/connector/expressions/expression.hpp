// Spark 4.0.1 connector expressions Java roles / expressions.scala resolved descriptors.
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/expressions/literal.hpp"
#include <functional>

namespace lemo::catalyst::connector {

// Connector descriptions, not executable SQL expressions. No parser, row
// evaluator, closure or native function pointer enters the public scan report.
class Expression : public execution::PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const Expression>;
    using Children = std::vector<Ptr>;
    virtual Children children() const = 0;
    virtual std::string describe() const = 0;
    // Java Object identity remains the default. Source value descriptors
    // override these; providers can retain their own equality contract.
    virtual bool equals(const Expression &other) const { return this == &other; }
    virtual size_t hash_code() const { return std::hash<const void *>{}(this); }
protected:
    explicit Expression(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};

bool expression_arrays_equal(const Expression::Children &, const Expression::Children &);
size_t expression_array_hash(const Expression::Children &);

class NamedReference : public Expression {
public:
    virtual const std::vector<std::string> &field_names() const = 0;
    Children children() const final { return {}; }
protected:
    explicit NamedReference(PlanningOwnerAccess &access) noexcept : Expression(access) {}
};

class FieldReference final : public NamedReference {
    struct GCArgs {
        std::vector<std::string> parts;
    };
    friend struct catalyst::NodeFactory<FieldReference>;
    static GCArgs prepare(PlanningOwnerAccess &, std::vector<std::string> parts) {
        return {std::move(parts)};
    }
public:
    FieldReference(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NamedReference(access), parts_(std::move(args.parts)) {}
    const std::vector<std::string> &field_names() const override { return parts_; }
    bool equals(const Expression &) const override;
    size_t hash_code() const override;
    std::string describe() const override {
        std::string result;
        for (const auto &part : parts_) {
            if (!result.empty()) result += '.';
            result += '`';
            for (char character : part) {
                result += character;
                if (character == '`') result += '`';
            }
            result += '`';
        }
        return result;
    }
private:
    std::vector<std::string> parts_;
};

class Literal : public Expression {
public:
    virtual const duckdb::Value &value() const = 0;
    virtual const catalyst::AnnotatedType &data_type() const = 0;
    Children children() const final { return {}; }
protected:
    explicit Literal(PlanningOwnerAccess &access) noexcept : Expression(access) {}
};

class LiteralValue final : public Literal {
    using Fields = catalyst::PlanningFields<catalyst::QualifiedNative<duckdb::Value>,
        catalyst::QualifiedNative<catalyst::AnnotatedType>>;
    struct GCArgs {
        Fields fields;
    };
    friend struct catalyst::NodeFactory<LiteralValue>;
    static GCArgs prepare(PlanningOwnerAccess &, duckdb::Value value, catalyst::AnnotatedType type) {
        if (!value.type().EqualsIncludingCollation(type.native_type)) {
            throw std::invalid_argument("connector literal value/type mismatch");
        }
        return {Fields({catalyst::qualify_native(std::move(value)), catalyst::qualify_native(std::move(type))})};
    }
public:
    LiteralValue(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Literal(access), fields_(std::move(args.fields)) {}
    const duckdb::Value &value() const override { return fields_.get<0>().get(); }
    const catalyst::AnnotatedType &data_type() const override { return fields_.get<1>().get(); }
    bool equals(const Expression &) const override;
    size_t hash_code() const override;
    std::string describe() const override { return value().ToSQLString(); }
    void Trace(cppgc::Visitor *visitor) const override {
        Literal::Trace(visitor);
        fields_.Trace(visitor);
    }
private:
    Fields fields_;
};

class Transform : public Expression {
public:
    virtual const std::string &name() const = 0;
    virtual Children arguments() const = 0;
    Children children() const final { return arguments(); }
    std::string describe() const override {
        std::string result = name() + "(";
        auto values = arguments();
        for (size_t i = 0; i < values.size(); ++i) {
            if (i) result += ", ";
            result += values[i]->describe();
        }
        return result + ")";
    }
protected:
    explicit Transform(PlanningOwnerAccess &access) noexcept : Expression(access) {}
};

// NamedTransform's source extractor accepts any Transform by name/arguments;
// identity, bucket, sorted_bucket, years/months/days/hours use this same source
// representation. Factories do not invent a hash or evaluate a transform.
class ApplyTransform final : public Transform {
    using Stored = std::vector<cppgc::Member<const Expression>>;
    struct GCArgs {
        std::string name;
        Stored arguments;
    };
    friend struct catalyst::NodeFactory<ApplyTransform>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string name, Children arguments) {
        Stored stored;
        for (auto argument : arguments) {
            if (!argument) throw std::invalid_argument("null connector transform argument");
            stored.push_back(access.member(argument));
        }
        return {std::move(name), std::move(stored)};
    }
public:
    ApplyTransform(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Transform(access), name_(std::move(args.name)), arguments_(std::move(args.arguments)) {}
    const std::string &name() const override { return name_; }
    Children arguments() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<Stored>::read(access, arguments_);
    }
    void Trace(cppgc::Visitor *visitor) const override {
        Transform::Trace(visitor);
        for (auto argument : arguments_) visitor->Trace(argument);
    }
private:
    std::string name_;
    Stored arguments_;
};

enum class SortDirection { Ascending, Descending };
enum class NullOrdering { NullsFirst, NullsLast };

class SortOrder : public Expression {
public:
    virtual Ptr expression() const = 0;
    virtual SortDirection direction() const = 0;
    virtual NullOrdering null_ordering() const = 0;
    Children children() const final { return {expression()}; }
    std::string describe() const override {
        return expression()->describe() +
            (direction() == SortDirection::Ascending ? " ASC" : " DESC") +
            (null_ordering() == NullOrdering::NullsFirst ? " NULLS FIRST" : " NULLS LAST");
    }
protected:
    explicit SortOrder(PlanningOwnerAccess &access) noexcept : Expression(access) {}
};

class SortValue final : public SortOrder {
    struct GCArgs {
        cppgc::Member<const Expression> expression;
        SortDirection direction;
        NullOrdering nulls;
    };
    friend struct catalyst::NodeFactory<SortValue>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr expression,
            SortDirection direction, NullOrdering nulls) {
        if (!expression) throw std::invalid_argument("null connector sort expression");
        return {access.member(expression), direction, nulls};
    }
public:
    SortValue(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : SortOrder(access), expression_(args.expression), direction_(args.direction), nulls_(args.nulls) {}
    Ptr expression() const override { return catalyst::CurrentAccess::get().local(expression_); }
    SortDirection direction() const override { return direction_; }
    NullOrdering null_ordering() const override { return nulls_; }
    bool equals(const Expression &) const override;
    size_t hash_code() const override;
    void Trace(cppgc::Visitor *visitor) const override {
        SortOrder::Trace(visitor);
        visitor->Trace(expression_);
    }
private:
    cppgc::Member<const Expression> expression_;
    SortDirection direction_;
    NullOrdering nulls_;
};

} // namespace lemo::catalyst::connector
