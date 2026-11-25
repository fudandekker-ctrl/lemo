// Spark 4.0.1 connector Predicate.java; shared by planning and runtime filtering.
#pragma once
#include "lemo/catalyst/connector/expressions/expression.hpp"
namespace lemo::catalyst::connector::filter {
// Retain the existing public provider role; these are descriptors, never row evaluators.
class Predicate : public connector::Expression {
public:
    using Ptr = PlanningBorrow<const Predicate>;
    virtual const std::string &name() const = 0;
protected:
    explicit Predicate(PlanningOwnerAccess &access) noexcept : connector::Expression(access) {}
};
using PredicatePtr = Predicate::Ptr;
class PredicateValue : public Predicate {
protected:
    using Stored = std::vector<cppgc::Member<const connector::Expression>>;
    struct GCArgs { std::string name; Stored children; };
    static GCArgs prepare_value(PlanningOwnerAccess &access, std::string name, Children children) {
        Stored stored;
        for (const auto &child : children) {
            if (!child) throw std::invalid_argument("null connector predicate child");
            stored.push_back(access.member(child));
        }
        return {std::move(name), std::move(stored)};
    }
private:
    friend struct catalyst::NodeFactory<PredicateValue>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string name, Children children) {
        return prepare_value(access, std::move(name), std::move(children));
    }
public:
    PredicateValue(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Predicate(access), name_(std::move(args.name)), children_(std::move(args.children)) {}
    const std::string &name() const override { return name_; }
    bool equals(const connector::Expression &) const override;
    size_t hash_code() const override;
    Children children() const override { auto access = CurrentAccess::get(); return FieldRead<Stored>::read(access, children_); }
    std::string describe() const override {
        std::string text = name() + '(';
        const auto values = children();
        for (size_t i = 0; i < values.size(); ++i) { if (i) text += ", "; text += values[i]->describe(); }
        return text + ')';
    }
    void Trace(cppgc::Visitor *visitor) const override {
        Predicate::Trace(visitor); for (const auto &child : children_) visitor->Trace(child);
    }
private:
    const std::string name_;
    const Stored children_;
};
} // namespace lemo::catalyst::connector::filter
