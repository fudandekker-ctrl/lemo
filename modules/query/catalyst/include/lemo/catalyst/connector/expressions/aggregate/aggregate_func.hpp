// Apache Spark 4.0.1 connector/expressions/aggregate/*.java, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Licensed under Apache 2.0.
#pragma once
#include "lemo/catalyst/connector/expressions/expression.hpp"
namespace lemo::catalyst::connector::aggregate {
// Descriptors only. No state, update/merge or scalar evaluation lives here.
class AggregateFunc : public connector::Expression {
public:
    using Ptr = PlanningBorrow<const AggregateFunc>;
protected:
    explicit AggregateFunc(PlanningOwnerAccess &access) noexcept : Expression(access) {}
};
class Min final : public AggregateFunc {
    struct GCArgs { cppgc::Member<const connector::Expression> column; };
    friend struct catalyst::NodeFactory<Min>;
    static GCArgs prepare(PlanningOwnerAccess &access, connector::Expression::Ptr column) {
        if (!column) throw std::invalid_argument("Min requires its input expression");
        return {access.member(column)};
    }
public:
    Min(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AggregateFunc(access), column_(args.column) {}
    connector::Expression::Ptr column() const { return CurrentAccess::get().local(column_); }
    Children children() const override { return {column()}; }
    std::string describe() const override;
    void Trace(cppgc::Visitor *visitor) const override { AggregateFunc::Trace(visitor); visitor->Trace(column_); }
private:
    cppgc::Member<const connector::Expression> column_;
};
class Max final : public AggregateFunc {
    struct GCArgs { cppgc::Member<const connector::Expression> column; };
    friend struct catalyst::NodeFactory<Max>;
    static GCArgs prepare(PlanningOwnerAccess &access, connector::Expression::Ptr column) {
        if (!column) throw std::invalid_argument("Max requires its input expression");
        return {access.member(column)};
    }
public:
    Max(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AggregateFunc(access), column_(args.column) {}
    connector::Expression::Ptr column() const { return CurrentAccess::get().local(column_); }
    Children children() const override { return {column()}; }
    std::string describe() const override;
    void Trace(cppgc::Visitor *visitor) const override { AggregateFunc::Trace(visitor); visitor->Trace(column_); }
private:
    cppgc::Member<const connector::Expression> column_;
};
class Count final : public AggregateFunc {
    struct GCArgs { cppgc::Member<const connector::Expression> column; bool is_distinct; };
    friend struct catalyst::NodeFactory<Count>;
    static GCArgs prepare(PlanningOwnerAccess &access, connector::Expression::Ptr column, bool is_distinct) {
        if (!column) throw std::invalid_argument("Count requires its input expression");
        return {access.member(column), is_distinct};
    }
public:
    Count(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AggregateFunc(access), column_(args.column), is_distinct_(args.is_distinct) {}
    connector::Expression::Ptr column() const { return CurrentAccess::get().local(column_); }
    bool is_distinct() const { return is_distinct_; }
    Children children() const override { return {column()}; }
    std::string describe() const override;
    void Trace(cppgc::Visitor *visitor) const override { AggregateFunc::Trace(visitor); visitor->Trace(column_); }
private:
    cppgc::Member<const connector::Expression> column_;
    const bool is_distinct_;
};
class Sum final : public AggregateFunc {
    struct GCArgs { cppgc::Member<const connector::Expression> column; bool is_distinct; };
    friend struct catalyst::NodeFactory<Sum>;
    static GCArgs prepare(PlanningOwnerAccess &access, connector::Expression::Ptr column, bool is_distinct) {
        if (!column) throw std::invalid_argument("Sum requires its input expression");
        return {access.member(column), is_distinct};
    }
public:
    Sum(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AggregateFunc(access), column_(args.column), is_distinct_(args.is_distinct) {}
    connector::Expression::Ptr column() const { return CurrentAccess::get().local(column_); }
    bool is_distinct() const { return is_distinct_; }
    Children children() const override { return {column()}; }
    std::string describe() const override;
    void Trace(cppgc::Visitor *visitor) const override { AggregateFunc::Trace(visitor); visitor->Trace(column_); }
private:
    cppgc::Member<const connector::Expression> column_;
    const bool is_distinct_;
};
class Avg final : public AggregateFunc {
    struct GCArgs { cppgc::Member<const connector::Expression> column; bool is_distinct; };
    friend struct catalyst::NodeFactory<Avg>;
    static GCArgs prepare(PlanningOwnerAccess &access, connector::Expression::Ptr column, bool is_distinct) {
        if (!column) throw std::invalid_argument("Avg requires its input expression");
        return {access.member(column), is_distinct};
    }
public:
    Avg(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AggregateFunc(access), column_(args.column), is_distinct_(args.is_distinct) {}
    connector::Expression::Ptr column() const { return CurrentAccess::get().local(column_); }
    bool is_distinct() const { return is_distinct_; }
    Children children() const override { return {column()}; }
    std::string describe() const override;
    void Trace(cppgc::Visitor *visitor) const override { AggregateFunc::Trace(visitor); visitor->Trace(column_); }
private:
    cppgc::Member<const connector::Expression> column_;
    const bool is_distinct_;
};
class CountStar final : public AggregateFunc {
    struct GCArgs {};
    friend struct catalyst::NodeFactory<CountStar>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    CountStar(PlanningOwnerAccess &access, GCArgs &&) noexcept : AggregateFunc(access) {}
    Children children() const override { return {}; }
    std::string describe() const override { return "COUNT(*)"; }
};
class GeneralAggregateFunc final : public AggregateFunc {
    using StoredInputs = std::vector<cppgc::Member<const connector::Expression>>;
    using StoredOrdering = std::vector<cppgc::Member<const connector::SortValue>>;
    struct GCArgs {
        std::string name;
        bool is_distinct;
        StoredInputs children;
        StoredOrdering ordering;
    };
    friend struct catalyst::NodeFactory<GeneralAggregateFunc>;
    static GCArgs prepare(PlanningOwnerAccess &, std::string, bool, Children,
        std::vector<PlanningBorrow<const connector::SortValue>> = {});
public:
    GeneralAggregateFunc(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AggregateFunc(access), name_(std::move(args.name)), is_distinct_(args.is_distinct),
          children_(std::move(args.children)), ordering_(std::move(args.ordering)) {}
    const std::string &name() const { return name_; }
    bool is_distinct() const { return is_distinct_; }
    Children children() const override { auto access = CurrentAccess::get(); return FieldRead<StoredInputs>::read(access, children_); }
    std::vector<PlanningBorrow<const connector::SortValue>> ordering_within_groups() const {
        auto access = CurrentAccess::get(); return FieldRead<StoredOrdering>::read(access, ordering_);
    }
    std::string describe() const override;
    bool equals(const connector::Expression &) const override;
    size_t hash_code() const override;
    void Trace(cppgc::Visitor *visitor) const override {
        AggregateFunc::Trace(visitor);
        for (const auto &child : children_) visitor->Trace(child);
        for (const auto &order : ordering_) visitor->Trace(order);
    }
private:
    const std::string name_;
    const bool is_distinct_;
    const StoredInputs children_;
    const StoredOrdering ordering_;
};
class UserDefinedAggregateFunc : public AggregateFunc {
protected:
    using StoredInputs = std::vector<cppgc::Member<const connector::Expression>>;
    struct GCArgs {
        std::string name, canonical_name;
        bool is_distinct;
        StoredInputs children;
    };
    friend struct catalyst::NodeFactory<UserDefinedAggregateFunc>;
    static GCArgs prepare(PlanningOwnerAccess &, std::string, std::string, bool, Children);
public:
    UserDefinedAggregateFunc(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AggregateFunc(access), name_(std::move(args.name)), canonical_name_(std::move(args.canonical_name)),
          is_distinct_(args.is_distinct), children_(std::move(args.children)) {}
    const std::string &name() const { return name_; }
    const std::string &canonical_name() const { return canonical_name_; }
    bool is_distinct() const { return is_distinct_; }
    Children children() const override { auto access = CurrentAccess::get(); return FieldRead<StoredInputs>::read(access, children_); }
    std::string describe() const override;
    bool equals(const connector::Expression &) const override;
    size_t hash_code() const override;
    void Trace(cppgc::Visitor *visitor) const override {
        AggregateFunc::Trace(visitor); for (const auto &child : children_) visitor->Trace(child);
    }
private:
    const std::string name_, canonical_name_;
    const bool is_distinct_;
    const StoredInputs children_;
};
} // namespace lemo::catalyst::connector::aggregate
