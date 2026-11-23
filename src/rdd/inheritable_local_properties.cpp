// Native host adaptation of Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// SparkContext.scala:378-385,799-803,2451-2456,2887-2890; Utils.scala:2996-3003.
#include "cspark/rdd/inheritable_local_properties.hpp"
namespace cspark::util {
InheritableLocalProperties::InheritableLocalProperties()
    : key_(std::make_shared<ThreadContext::Key>()) {
    key_->child_clone = [](const ThreadContext::Value &value) -> ThreadContext::Value {
        const auto &properties = std::any_cast<const std::shared_ptr<LocalProperties> &>(*value);
        return std::make_shared<const std::any>(clone_properties(properties));
    };
}
std::shared_ptr<LocalProperties> InheritableLocalProperties::get() const {
    const auto value = ThreadContext::get_or_initialize(key_, []() -> ThreadContext::Value {
        return std::make_shared<const std::any>(std::make_shared<LocalProperties>());
    });
    return std::any_cast<const std::shared_ptr<LocalProperties> &>(*value);
}
void InheritableLocalProperties::set(std::shared_ptr<LocalProperties> properties) {
    ThreadContext::set(key_, std::make_shared<const std::any>(std::move(properties)));
}
} // namespace cspark::util
