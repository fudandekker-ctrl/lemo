// Native host adaptation of Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// SparkContext.scala:378-385,799-803,2451-2456,2887-2890; Utils.scala:2996-3003.
#pragma once
#include "cspark/rdd/rdd_base.hpp"
#include "cspark/rdd/inheritable_local_properties.hpp"
#include <atomic>
#include <functional>
namespace cspark {
// Native application host for RDD construction. The application shares this
// Context across queries. It supplies actual origin/stack capture and binds the
// real request thread using ThreadContext; foreign threads are not auto-bound.
// This host owns neither cluster shutdown nor persistent/shuffle/environment
// services: inherited unsupported operations continue to reject explicitly.
class NativeSparkContext final : public SparkContext {
public:
    using CallSiteCapture = std::function<util::CallSite()>;
    explicit NativeSparkContext(CallSiteCapture);
    int32_t new_rdd_id() override;
    std::shared_ptr<LocalProperties> get_local_properties() const override;
    void set_local_properties(std::shared_ptr<LocalProperties>) override;
protected:
    util::CallSite capture_call_site() const override;
private:
    std::atomic<int32_t> next_rdd_id_{0};
    util::InheritableLocalProperties properties_;
    // Called on the constructing RDD's thread, only when a source override is
    // absent. Captures must own their state and support concurrent callers.
    const CallSiteCapture capture_;
};
} // namespace cspark
