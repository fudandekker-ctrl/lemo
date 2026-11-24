// Native host adaptation of Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// SparkContext.scala:378-385,799-803,2451-2456,2887-2890; Utils.scala:2996-3003.
#include "cspark/rdd/native_spark_context.hpp"
#include <map>
#include <mutex>
#include <stdexcept>
#include "cspark/rdd/shuffle_dependency.hpp"
namespace cspark {
namespace {
struct NativeContextOwners {
    std::mutex mutex;
    std::map<const NativeSparkContext *, std::weak_ptr<NativeSparkContext>> owners;
};
NativeContextOwners &native_context_owners() { static NativeContextOwners owners; return owners; }
std::shared_ptr<NativeSparkContext> publish_native_context(std::shared_ptr<NativeSparkContext> context) {
    auto &registry = native_context_owners();
    std::lock_guard<std::mutex> guard(registry.mutex);
    for (auto it = registry.owners.begin(); it != registry.owners.end();)
        if (it->second.expired()) it = registry.owners.erase(it); else ++it;
    registry.owners.emplace(context.get(), context);
    return context;
}
}
std::shared_ptr<NativeSparkContext> NativeSparkContext::create_native_safe(NativeCallSiteCapture capture) {
    if (!capture) throw std::invalid_argument("owned native Context requires its actual call-site source");
    return publish_native_context(std::make_shared<NativeSparkContext>(capture));
}
std::shared_ptr<NativeSparkContext> NativeSparkContext::create_native_safe(NativeCallSiteCapture capture,
        NativeShuffleHostOptions options) {
    if (!capture) throw std::invalid_argument("owned native Context requires its actual call-site source");
    if (!std::holds_alternative<NoExternalDriverRegistration>(options.driver_registration) || options.cleaner.use_count())
        throw std::invalid_argument("owned native Context callbacks require explicit native provider qualification");
    return publish_native_context(std::make_shared<NativeSparkContext>(capture, std::move(options)));
}
bool NativeSparkContext::is_native_safe(const std::shared_ptr<NativeSparkContext> &context) {
    if (!context) return false;
    auto &registry = native_context_owners();
    std::lock_guard<std::mutex> guard(registry.mutex);
    const auto found = registry.owners.find(context.get());
    if (found == registry.owners.end()) return false;
    const auto actual = found->second.lock();
    return actual && actual.get() == context.get() &&
        !actual.owner_before(context) && !context.owner_before(actual);
}
class NativeShuffleRegistration final : public shuffle::ShuffleRegistration {
public:
    explicit NativeShuffleRegistration(std::shared_ptr<const NativeShuffleHandle::Identity> identity)
        : identity_(std::move(identity)) {}
    std::shared_ptr<shuffle::ShuffleHandle> register_shuffle(int32_t id,
        const std::shared_ptr<const rdd::ShuffleDependencyNode> &dependency) override {
        if (!dependency || !dependency->shuffle_rdd() || !dependency->partitioner() ||
            dependency->shuffle_id()!=id || dependency->shuffle_handle())
            throw std::invalid_argument("Native Shuffle registration requires matching unpublished dependency");
        const auto context=std::dynamic_pointer_cast<NativeSparkContext>(dependency->shuffle_rdd()->context());
        if (!context || context->shuffle_identity_!=identity_ || context->shuffle_registration_.get()!=this)
            throw std::invalid_argument("Native Shuffle registration belongs to another Context");
        return std::shared_ptr<NativeShuffleHandle>(new NativeShuffleHandle(id,identity_,dependency));
    }
private:
    const std::shared_ptr<const NativeShuffleHandle::Identity> identity_;
};
NativeSparkContext::NativeSparkContext(CallSiteCapture capture)
    : configuration_(std::make_shared<SparkConf>(false)), capture_(std::move(capture)) {
    if (!capture_) throw std::invalid_argument("NativeSparkContext requires actual call-site capture");
}
NativeSparkContext::NativeSparkContext(CallSiteCapture capture, NativeShuffleHostOptions options)
    : configuration_(std::make_shared<SparkConf>(false)), shuffle_host_(std::move(options)), shuffle_identity_(std::make_shared<NativeShuffleHandle::Identity>()),
      shuffle_registration_(std::make_shared<NativeShuffleRegistration>(shuffle_identity_)), capture_(std::move(capture)) {
    if (!capture_) throw std::invalid_argument("NativeSparkContext requires actual call-site capture");
}
int32_t NativeSparkContext::new_shuffle_id() {
    if (!shuffle_host_) throw std::logic_error("NativeSparkContext Shuffle declaration host is not connected");
    return next_shuffle_id_.fetch_add(1,std::memory_order_relaxed);
}
std::shared_ptr<shuffle::ShuffleRegistration> NativeSparkContext::shuffle_registration() const {
    if (!shuffle_host_) throw std::logic_error("NativeSparkContext Shuffle declaration host is not connected");
    return shuffle_registration_;
}
std::shared_ptr<ContextCleaner> NativeSparkContext::cleaner() const {
    // Absence is real for this native host's accumulator-registration role.
    // This does not install persistence cleanup or any Shuffle/driver service.
    return shuffle_host_ ? shuffle_host_->cleaner : nullptr;
}
bool NativeSparkContext::push_based_shuffle_enabled() const {
    if (!shuffle_host_) throw std::logic_error("NativeSparkContext Shuffle declaration host is not connected");
    return shuffle_host_->push_based_shuffle_enabled;
}
std::shared_ptr<shuffle::api::ShuffleDriverComponents> NativeSparkContext::shuffle_driver_components() const {
    if (!shuffle_host_) throw std::logic_error("NativeSparkContext Shuffle declaration host is not connected");
    const auto external=std::get_if<ExternalShuffleDriver>(&shuffle_host_->driver_registration);
    if (!external) throw std::logic_error("Native Shuffle declaration has no full driver components");
    return external->driver;
}
void NativeSparkContext::register_shuffle_driver(int32_t id) const {
    if (!shuffle_host_) throw std::logic_error("NativeSparkContext Shuffle declaration host is not connected");
    // ShuffleDriverComponents.java:55 permits absent external registration.
    // This does not supply initialize/remove/cleanup or reliable storage.
    if (std::holds_alternative<NoExternalDriverRegistration>(shuffle_host_->driver_registration)) return;
    SparkContext::register_shuffle_driver(id);
}
resource::ResourceProfile::Ptr NativeSparkContext::default_resource_profile() const {
    // Preserve Spark's process-first default-profile configuration authority.
    // Do not reset the source cache or pretend SQLConf recalculates resources.
    return resource::ResourceProfile::get_or_create_default_profile(*configuration_);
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
