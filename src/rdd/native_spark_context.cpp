// Native host adaptation of Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// SparkContext.scala:378-385,799-803,2451-2456,2887-2890; Utils.scala:2996-3003.
#include "cspark/rdd/native_spark_context.hpp"
#include <stdexcept>
namespace cspark {
NativeSparkContext::NativeSparkContext(CallSiteCapture capture) : capture_(std::move(capture)) {
    if (!capture_) throw std::invalid_argument("NativeSparkContext requires actual call-site capture");
}
int32_t NativeSparkContext::new_rdd_id() {
    return next_rdd_id_.fetch_add(1, std::memory_order_relaxed);
}
std::shared_ptr<LocalProperties> NativeSparkContext::get_local_properties() const {
    return properties_.get();
}
void NativeSparkContext::set_local_properties(std::shared_ptr<LocalProperties> properties) {
    properties_.set(std::move(properties));
}
util::CallSite NativeSparkContext::capture_call_site() const {
    return capture_();
}
} // namespace cspark
