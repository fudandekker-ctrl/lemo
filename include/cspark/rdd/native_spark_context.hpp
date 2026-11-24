// Native host adaptation of Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// SparkContext.scala:378-385,799-803,2451-2456,2887-2890; Utils.scala:2996-3003.
#pragma once
#include "cspark/rdd/rdd_base.hpp"
#include "cspark/rdd/inheritable_local_properties.hpp"
#include "cspark/configuration/spark_conf.hpp"
#include "cspark/rdd/resource_profile.hpp"
#include "cspark/rdd/native_shuffle_host.hpp"
#include <atomic>
#include <optional>
#include <functional>
namespace cspark {
// Native application host for RDD construction. The application shares this
// Context across queries. It supplies actual origin/stack capture and binds the
// real request thread using ThreadContext; foreign threads are not auto-bound.
// The optional Shuffle host owns declarations only, never runtime layouts or
// selected outputs. Cluster shutdown, persistence and full environment remain
// explicitly unsupported.
class NativeSparkContext final : public SparkContext {
public:
    using CallSiteCapture = std::function<util::CallSite()>;
    using NativeCallSiteCapture = util::CallSite (*)();
    // These sources have no captured native/managed owning payload. Custom
    // captures retain the ordinary native API and require their own reviewed
    // source witness before a planning graph can hold them.
    static std::shared_ptr<NativeSparkContext> create_native_safe(NativeCallSiteCapture);
    static std::shared_ptr<NativeSparkContext> create_native_safe(NativeCallSiteCapture, NativeShuffleHostOptions);
    static bool is_native_safe(const std::shared_ptr<NativeSparkContext> &);
    explicit NativeSparkContext(CallSiteCapture);
    NativeSparkContext(CallSiteCapture, NativeShuffleHostOptions);
    int32_t new_shuffle_id() override;
    std::shared_ptr<shuffle::ShuffleRegistration> shuffle_registration() const override;
    std::shared_ptr<ContextCleaner> cleaner() const override;
    std::shared_ptr<shuffle::api::ShuffleDriverComponents> shuffle_driver_components() const override;
    void register_shuffle_driver(int32_t) const override;
    bool push_based_shuffle_enabled() const override;
    int32_t new_rdd_id() override;
    // Legacy native constructors install no Spark resource overrides. This is
    // an owned SparkConf(false), not SQLConf or an invented system lookup.
    const SparkConf &spark_conf() const { return *configuration_; }
    resource::ResourceProfile::Ptr default_resource_profile() const;
    std::shared_ptr<LocalProperties> get_local_properties() const override;
    void set_local_properties(std::shared_ptr<LocalProperties>) override;
protected:
    util::CallSite capture_call_site() const override;
private:
    friend class NativeShuffleRegistration;
    friend class NativeShuffleHandle;
    const std::shared_ptr<const SparkConf> configuration_;
    std::atomic<int32_t> next_rdd_id_{0};
    std::atomic<int32_t> next_shuffle_id_{0};
    const std::optional<NativeShuffleHostOptions> shuffle_host_;
    const std::shared_ptr<const NativeShuffleHandle::Identity> shuffle_identity_;
    const std::shared_ptr<shuffle::ShuffleRegistration> shuffle_registration_;
    util::InheritableLocalProperties properties_;
    // Called on the constructing RDD's thread, only when a source override is
    // absent. Captures must own their state and support concurrent callers.
    const CallSiteCapture capture_;
};
} // namespace cspark
