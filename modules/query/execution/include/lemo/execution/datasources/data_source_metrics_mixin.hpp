// Apache Spark 4.0.1 DataSourceMetricsMixin.scala / ExternalEngineDatasourceRDD.scala.
// Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/execution/metric/sql_metrics.hpp"
namespace lemo::execution::datasources {
class DataSourceMetricsMixin : public cppgc::GarbageCollectedMixin {
public:
    void Trace(cppgc::Visitor *) const override {}
    virtual metric::SQLMetricMap get_metrics() const = 0;
};
class ExternalEngineDatasourceRDD : public cppgc::GarbageCollectedMixin {
public:
    void Trace(cppgc::Visitor *) const override {}
    virtual std::string external_engine_query() const = 0;
};
} // namespace lemo::execution::datasources
