// Apache Spark 4.0.1 connector/read/SupportsPushDown*.java, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Licensed under Apache 2.0.
#pragma once
#include "lemo/catalyst/connector/read/scan_builder.hpp"
#include "lemo/catalyst/connector/expressions/filter/predicate.hpp"
namespace lemo::sql::sources { class Filter; }
namespace lemo::catalyst {
class SupportsPushDownFilters : public cppgc::GarbageCollectedMixin {
public:
    using Filters = std::vector<PlanningBorrow<const sql::sources::Filter>>;
    void Trace(cppgc::Visitor *) const override {}
    virtual Filters push_filters(const Filters &) const = 0;
    virtual Filters pushed_filters() const = 0;
};
class SupportsPushDownV2Filters : public cppgc::GarbageCollectedMixin {
public:
    using Predicates = std::vector<connector::filter::Predicate::Ptr>;
    void Trace(cppgc::Visitor *) const override {}
    // Both fully evaluated and coarse filters are pushed. Only the returned
    // residual list decides which expressions still need engine evaluation.
    virtual Predicates push_predicates(const Predicates &) const = 0;
    virtual Predicates pushed_predicates() const = 0;
};
class SupportsPushDownRequiredColumns : public cppgc::GarbageCollectedMixin {
public:
    void Trace(cppgc::Visitor *) const override {}
    virtual void prune_columns(const PlanSchema &) const = 0;
};
class SupportsPushDownLimit : public cppgc::GarbageCollectedMixin {
public:
    void Trace(cppgc::Visitor *) const override {}
    virtual bool push_limit(int32_t) const = 0;
    virtual bool is_partially_pushed() const { return true; }
};
class SupportsPushDownOffset : public cppgc::GarbageCollectedMixin {
public:
    void Trace(cppgc::Visitor *) const override {}
    virtual bool push_offset(int32_t) const = 0;
};
class SupportsPushDownTopN : public cppgc::GarbageCollectedMixin {
public:
    using Ordering = std::vector<PlanningBorrow<const connector::SortOrder>>;
    void Trace(cppgc::Visitor *) const override {}
    virtual bool push_top_n(const Ordering &, int32_t) const = 0;
    virtual bool is_partially_pushed() const { return true; }
};
class SupportsPushDownTableSample : public cppgc::GarbageCollectedMixin {
public:
    void Trace(cppgc::Visitor *) const override {}
    virtual bool push_table_sample(double lower, double upper, bool replacement, int64_t seed) const = 0;
};
} // namespace lemo::catalyst
