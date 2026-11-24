#pragma once
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/catalyst/trees/planning_callable.hpp"
#include "cspark/catalyst/planning_sql_conf.hpp"
#include "cspark/sql/internal/sql_conf_module.hpp"

namespace cspark::catalyst {
// Persistent planning settings expose only closed native values and traced
// callback state. The legacy std::function settings remain invocation-local.
struct PlanningPlanChangeLogSettings {
    using Sink = PlanningClosure<void(PlanChangeLogLevel, const std::string &)>;
    using Filter = std::optional<std::vector<std::string>>;
    using StoredValues = std::tuple<PlanChangeLogLevel, Filter, Filter,
        std::optional<typename FieldCodec<Sink>::Stored>>;
    struct Stored { StoredValues values; };
    PlanChangeLogLevel level = PlanChangeLogLevel::Trace;
    std::optional<std::set<std::string>> rules, batches;
    std::optional<Sink> sink;
    Stored store(PlanningOwnerAccess &access) const {
        const auto filter = [](const auto &value) -> Filter {
            if (!value) return {};
            return std::vector<std::string>(value->begin(), value->end());
        };
        return {StoredValues{level, filter(rules), filter(batches),
            FieldCodec<std::optional<Sink>>::store(access, sink)}};
    }
    static Stored store(PlanningOwnerAccess &access, const PlanningPlanChangeLogSettings &value) {
        return value.store(access);
    }
    // Load the closed local recipe, without creating an opaque adapter. The
    // distinct Stored wrapper makes FieldRead return this exact local type.
    static PlanningPlanChangeLogSettings load(PlanningOwnerAccess &access, const Stored &stored) {
        PlanningFieldTraits<StoredValues>::pin_into(access, stored.values);
        PlanningPlanChangeLogSettings result;
        const auto &values = stored.values;
        result.level = std::get<0>(values);
        const auto filter = [](const Filter &value) -> std::optional<std::set<std::string>> {
            if (!value) return {};
            return std::set<std::string>(value->begin(), value->end());
        };
        result.rules = filter(std::get<1>(values));
        result.batches = filter(std::get<2>(values));
        result.sink = FieldRead<std::decay_t<decltype(std::get<3>(values))>>::read(access, std::get<3>(values));
        return result;
    }
    static PlanChangeLogSettings read(PlanningOwnerAccess &access, const Stored &stored) {
        auto local = load(access, stored);
        PlanChangeLogSettings result;
        result.level = local.level;
        result.rules = std::move(local.rules);
        result.batches = std::move(local.batches);
        if (local.sink) result.sink = [callback=*local.sink](PlanChangeLogLevel level, const std::string &message) {
            callback(level, message);
        };
        return result;
    }
};
template<> struct PlanningFieldTraits<PlanningPlanChangeLogSettings::Stored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const PlanningPlanChangeLogSettings::Stored &stored) {
        PlanningFieldTraits<PlanningPlanChangeLogSettings::StoredValues>::trace(visitor, stored.values);
    }
    static void pin_into(PlanningOwnerAccess &access, const PlanningPlanChangeLogSettings::Stored &stored) {
        PlanningFieldTraits<PlanningPlanChangeLogSettings::StoredValues>::pin_into(access, stored.values);
    }
};
template<> struct FieldCodec<PlanningPlanChangeLogSettings> {
    using Stored = PlanningPlanChangeLogSettings::Stored;
    static Stored store(PlanningOwnerAccess &access, const PlanningPlanChangeLogSettings &local) {
        return local.store(access);
    }
};
template<> struct FieldRead<PlanningPlanChangeLogSettings::Stored> {
    using Local = PlanningPlanChangeLogSettings;
    static Local read(PlanningOwnerAccess &access, const Local::Stored &stored) {
        return Local::load(access, stored);
    }
};
struct PlanningRuleExecutorSettings {
    using Provider = PlanningClosure<bool()>;
    using StoredValues = std::tuple<bool, std::optional<bool>, bool, PlanningPlanChangeLogSettings::Stored,
        std::optional<typename FieldCodec<Provider>::Stored>>;
    struct Stored { StoredValues values; };
    bool testing = false;
    std::optional<bool> full_validation;
    bool lightweight_validation = true;
    PlanningPlanChangeLogSettings plan_change_log;
    std::optional<Provider> lightweight_validation_provider;
    Stored store(PlanningOwnerAccess &access) const {
        return {StoredValues{testing, full_validation, lightweight_validation, plan_change_log.store(access),
            FieldCodec<std::optional<Provider>>::store(access, lightweight_validation_provider)}};
    }
    static Stored store(PlanningOwnerAccess &access, const PlanningRuleExecutorSettings &value) {
        return value.store(access);
    }
    static PlanningRuleExecutorSettings load(PlanningOwnerAccess &access, const Stored &stored) {
        PlanningFieldTraits<StoredValues>::pin_into(access, stored.values);
        PlanningRuleExecutorSettings result;
        const auto &values = stored.values;
        result.testing = std::get<0>(values);
        result.full_validation = std::get<1>(values);
        result.lightweight_validation = std::get<2>(values);
        result.plan_change_log = PlanningPlanChangeLogSettings::load(access, std::get<3>(values));
        result.lightweight_validation_provider =
            FieldRead<std::decay_t<decltype(std::get<4>(values))>>::read(access, std::get<4>(values));
        return result;
    }
    static RuleExecutorSettings read(PlanningOwnerAccess &access, const Stored &stored) {
        PlanningFieldTraits<StoredValues>::pin_into(access, stored.values);
        const auto &values = stored.values;
        RuleExecutorSettings result;
        result.testing = std::get<0>(values);
        result.full_validation = std::get<1>(values);
        result.lightweight_validation = std::get<2>(values);
        result.plan_change_log = PlanningPlanChangeLogSettings::read(access, std::get<3>(values));
        const auto provider =
            FieldRead<std::decay_t<decltype(std::get<4>(values))>>::read(access, std::get<4>(values));
        if (provider) result.lightweight_validation_provider = [callback=*provider] { return callback(); };
        return result;
    }
};
template<> struct PlanningFieldTraits<PlanningRuleExecutorSettings::Stored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const PlanningRuleExecutorSettings::Stored &stored) {
        PlanningFieldTraits<PlanningRuleExecutorSettings::StoredValues>::trace(visitor, stored.values);
    }
    static void pin_into(PlanningOwnerAccess &access, const PlanningRuleExecutorSettings::Stored &stored) {
        PlanningFieldTraits<PlanningRuleExecutorSettings::StoredValues>::pin_into(access, stored.values);
    }
};
template<> struct FieldCodec<PlanningRuleExecutorSettings> {
    using Stored = PlanningRuleExecutorSettings::Stored;
    static Stored store(PlanningOwnerAccess &access, const PlanningRuleExecutorSettings &local) {
        return local.store(access);
    }
};
template<> struct FieldRead<PlanningRuleExecutorSettings::Stored> {
    using Local = PlanningRuleExecutorSettings;
    static Local read(PlanningOwnerAccess &access, const Local::Stored &stored) {
        return Local::load(access, stored);
    }
};
// Reuse the existing SQLConf snapshot policy, but retain only closed callbacks.
// In particular, the lightweight validation getter stays live and deferred.
inline PlanningRuleExecutorSettings planning_rule_executor_settings_from_sql_conf(
        PlanningOwnerAccess &access, const NativeSQLConfLease &conf,
        std::optional<PlanningPlanChangeLogSettings::Sink> sink = {}) {
    auto snapshot = rule_executor_settings_from_sql_conf(conf.get());
    PlanningRuleExecutorSettings result;
    result.testing = snapshot.testing;
    result.full_validation = snapshot.full_validation;
    result.lightweight_validation = snapshot.lightweight_validation;
    result.plan_change_log.level = snapshot.plan_change_log.level;
    result.plan_change_log.rules = std::move(snapshot.plan_change_log.rules);
    result.plan_change_log.batches = std::move(snapshot.plan_change_log.batches);
    result.plan_change_log.sink = std::move(sink);
    using Captures = std::tuple<QualifiedNative<NativeSQLConfLease>>;
    result.lightweight_validation_provider = PlanningRuleExecutorSettings::Provider::make(
        access, Captures{qualify_native(conf)},
        +[](PlanningOwnerAccess &, const Captures &captures) {
            return std::get<0>(captures).get().get()->get_conf(
                *sql::internal::SQLConfModule::get().lightweight_plan_change_validation);
        });
    return result;
}
} // namespace cspark::catalyst
