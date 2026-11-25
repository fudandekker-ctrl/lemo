// Apache Spark 4.0.1, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
// connector/distributions Java roles and distributions.scala implementations.
#pragma once
#include "lemo/catalyst/connector/expressions/expression.hpp"
namespace lemo::catalyst::connector {
class Distribution : public execution::PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const Distribution>;
    virtual std::string describe() const = 0;
protected:
    explicit Distribution(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class UnspecifiedDistribution : public Distribution {
protected:
    using Distribution::Distribution;
};
class ClusteredDistribution : public Distribution {
public:
    virtual Expression::Children clustering() const = 0;
protected:
    using Distribution::Distribution;
};
class OrderedDistribution : public Distribution {
public:
    using Ordering = std::vector<PlanningBorrow<const SortOrder>>;
    virtual Ordering ordering() const = 0;
protected:
    using Distribution::Distribution;
};
class UnspecifiedDistributionImpl final : public UnspecifiedDistribution {
    struct GCArgs {};
    friend struct catalyst::NodeFactory<UnspecifiedDistributionImpl>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    UnspecifiedDistributionImpl(PlanningOwnerAccess &access, GCArgs &&) noexcept : UnspecifiedDistribution(access) {}
    std::string describe() const override { return "UnspecifiedDistribution"; }
};
class ClusteredDistributionImpl final : public ClusteredDistribution {
    using Stored = std::vector<cppgc::Member<const Expression>>;
    struct GCArgs { Stored expressions; };
    friend struct catalyst::NodeFactory<ClusteredDistributionImpl>;
    static GCArgs prepare(PlanningOwnerAccess &access, Expression::Children expressions) {
        Stored stored;
        for (auto expression : expressions) {
            if (!expression) throw std::invalid_argument("null connector clustering expression");
            stored.push_back(access.member(expression));
        }
        return {std::move(stored)};
    }
public:
    ClusteredDistributionImpl(PlanningOwnerAccess &access, GCArgs &&args) noexcept : ClusteredDistribution(access), expressions_(std::move(args.expressions)) {}
    Expression::Children clustering() const override {
        auto access = CurrentAccess::get();
        return FieldRead<Stored>::read(access, expressions_);
    }
    std::string describe() const override {
        std::string result = "ClusteredDistribution(";
        for (auto expression : clustering()) { if (result.back() != '(') result += ", "; result += expression->describe(); }
        return result + ')';
    }
    void Trace(cppgc::Visitor *visitor) const override { Distribution::Trace(visitor); for (auto expression : expressions_) visitor->Trace(expression); }
private:
    Stored expressions_;
};
class OrderedDistributionImpl final : public OrderedDistribution {
    using Stored = std::vector<cppgc::Member<const SortOrder>>;
    struct GCArgs { Stored expressions; };
    friend struct catalyst::NodeFactory<OrderedDistributionImpl>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ordering expressions) {
        Stored stored;
        for (auto expression : expressions) {
            if (!expression) throw std::invalid_argument("null connector ordering expression");
            stored.push_back(access.member(expression));
        }
        return {std::move(stored)};
    }
public:
    OrderedDistributionImpl(PlanningOwnerAccess &access, GCArgs &&args) noexcept : OrderedDistribution(access), expressions_(std::move(args.expressions)) {}
    Ordering ordering() const override {
        auto access = CurrentAccess::get();
        return FieldRead<Stored>::read(access, expressions_);
    }
    std::string describe() const override {
        std::string result = "OrderedDistribution(";
        for (auto expression : ordering()) { if (result.back() != '(') result += ", "; result += expression->describe(); }
        return result + ')';
    }
    void Trace(cppgc::Visitor *visitor) const override { Distribution::Trace(visitor); for (auto expression : expressions_) visitor->Trace(expression); }
private:
    Stored expressions_;
};
class Distributions {
public:
    static PlanningBorrow<const UnspecifiedDistribution> unspecified(PlanningOwnerAccess &access) {
        return catalyst::NodeFactory<UnspecifiedDistributionImpl>::make(access);
    }
    static PlanningBorrow<const ClusteredDistribution> clustered(PlanningOwnerAccess &access, Expression::Children expressions) {
        return catalyst::NodeFactory<ClusteredDistributionImpl>::make(access, std::move(expressions));
    }
    static PlanningBorrow<const OrderedDistribution> ordered(PlanningOwnerAccess &access, OrderedDistribution::Ordering ordering) {
        return catalyst::NodeFactory<OrderedDistributionImpl>::make(access, std::move(ordering));
    }
};
} // namespace lemo::catalyst::connector
