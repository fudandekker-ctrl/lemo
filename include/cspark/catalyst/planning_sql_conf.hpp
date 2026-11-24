#pragma once
#include "cspark/catalyst/trees/planning_callable.hpp"
#include "cspark/sql/internal/sql_conf.hpp"
#include <thread>

namespace cspark::catalyst {
// An exact native-safe SQLConf identity, not a cloned snapshot or a general
// shared_ptr qualification. The low-level factory owns provenance validation.
class NativeSQLConfLease final {
public:
    using SQLConf=sql::internal::SQLConf;
    static NativeSQLConfLease create() {return acquire(SQLConf::create_native_safe());}
    static NativeSQLConfLease acquire(const SQLConf::Ptr &conf) {
        if(!SQLConf::is_native_safe(conf))throw std::invalid_argument("SQLConf has no native-safe factory provenance");
        return NativeSQLConfLease(conf);
    }
    const SQLConf::Ptr &get() const {validate();return conf_;}
    void validate() const {
        if(!SQLConf::is_native_safe(conf_))throw std::invalid_argument("invalid native SQLConf lease");
    }
private:
    explicit NativeSQLConfLease(SQLConf::Ptr conf) : conf_(std::move(conf)) {}
    SQLConf::Ptr conf_;
};
template<> struct NativeQualification<NativeSQLConfLease> {
    static void validate(const NativeSQLConfLease &lease) {lease.validate();}
    static NativeSQLConfLease prepare(NativeSQLConfLease lease) {lease.validate();return lease;}
};
// The low SQLConf observer holds only this stack scope, never a graph closure.
// Graph captures stay in a current-frame facade and must be owned by real
// managed Members or an external Root outside the scope.
class PlanningSQLConfWarningScope final : private sql::internal::SQLConf::WarningObserver {
public:
    using SQLConf=sql::internal::SQLConf;
    using Warning=PlanningClosure<void(const std::string &)>;
    PlanningSQLConfWarningScope(NativeSQLConfLease lease,Warning warning)
        : lease_(checked_lease(std::move(lease))),warning_(checked_warning(std::move(warning))),
          frame_(execution::CurrentAccess::get().frame_stamp()),thread_(std::this_thread::get_id()),guard_(*this) {}
    ~PlanningSQLConfWarningScope() noexcept override {
        try {check_frame();}catch(...) {std::terminate();}
    }
    PlanningSQLConfWarningScope(const PlanningSQLConfWarningScope &)=delete;
    PlanningSQLConfWarningScope &operator=(const PlanningSQLConfWarningScope &)=delete;
    PlanningSQLConfWarningScope(PlanningSQLConfWarningScope &&)=delete;
    PlanningSQLConfWarningScope &operator=(PlanningSQLConfWarningScope &&)=delete;
    static void *operator new(std::size_t)=delete;
    static void *operator new[](std::size_t)=delete;
private:
    static NativeSQLConfLease checked_lease(NativeSQLConfLease lease) {lease.validate();return lease;}
    static Warning checked_warning(Warning warning) {
        if(!warning)throw std::invalid_argument("planning SQLConf warning callback is empty");return warning;
    }
    void check_frame() const {
        if(thread_!=std::this_thread::get_id())throw std::logic_error("planning warning scope left its owner thread");
        auto access=execution::CurrentAccess::get();access.check_frame(frame_);
    }
    bool on_warning(const SQLConf &conf,const std::string &message) override {
        if(&conf!=lease_.get().get())return false;
        check_frame();warning_(message);return true;
    }
    NativeSQLConfLease lease_;
    Warning warning_;
    execution::PlanningFrameStamp frame_;
    std::thread::id thread_;
    SQLConf::WarningScope guard_;
};
} // namespace cspark::catalyst
