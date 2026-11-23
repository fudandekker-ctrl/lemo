// Native host adaptation of Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// SparkContext.scala:378-385,799-803,2451-2456,2887-2890; Utils.scala:2996-3003.
#pragma once
#include "cspark/rdd/local_properties.hpp"
#include "cspark/rdd/thread_context.hpp"
namespace cspark::util {
// SparkContext.scala:378-385,799-803. One key per application Context, stored
// only in ThreadContext's existing bindings. No process-wide property map.
class InheritableLocalProperties final {
public:
    InheritableLocalProperties();
    InheritableLocalProperties(const InheritableLocalProperties &) = delete;
    InheritableLocalProperties &operator=(const InheritableLocalProperties &) = delete;
    std::shared_ptr<LocalProperties> get() const;
    void set(std::shared_ptr<LocalProperties>);
private:
    const std::shared_ptr<ThreadContext::Key> key_;
};
} // namespace cspark::util
