// Apache Spark 4.0.1 sources/interfaces.scala: BaseRelation.
// Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache License 2.0.
#pragma once
#include "lemo/execution/query_execution.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
namespace lemo::sql::sources {
// V1 source-filter observation role. Concrete filter descriptors and native
// scan adapters own translation; this interface does not evaluate SQL values.
class Filter : public execution::PlanningHeapObject {
public:
    using Ptr = execution::PlanningBorrow<const Filter>;
    virtual ~Filter() = 0;
    virtual bool equals(const Filter &other) const { return this == &other; }
    virtual size_t hash_code() const { return std::hash<const void *>{}(this); }
    virtual std::string to_string() const { return "Filter"; }
protected:
    explicit Filter(execution::PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
inline Filter::~Filter() = default;
class BaseRelation : public execution::PlanningHeapObject {
public:
    using Ptr = execution::PlanningBorrow<const BaseRelation>;
    virtual execution::QueryExecutionSession::Ptr spark_session() const = 0;
    virtual catalyst::PlanSchema schema() const = 0;
    virtual int64_t size_in_bytes() const { return spark_session()->sql_conf()->default_size_in_bytes(); }
    virtual bool need_conversion() const { return true; }
    virtual std::vector<Filter::Ptr> unhandled_filters(const std::vector<Filter::Ptr> &filters) const { return filters; }
    // Object identity is the source default. Overrides may claim equality only
    // when the two relations read exactly the same data, including fixed input.
    virtual bool equals(const BaseRelation &other) const { return this == &other; }
    virtual size_t hash_code() const { return std::hash<const void *>{}(this); }
    virtual std::string to_string() const { return "BaseRelation"; }
protected:
    explicit BaseRelation(execution::PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
}
