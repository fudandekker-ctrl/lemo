#pragma once
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/catalyst/trees/planning_callable.hpp"

namespace cspark::catalyst {
// Persistent planning settings expose only closed native values and traced
// callback state. The legacy std::function settings remain invocation-local.
struct PlanningPlanChangeLogSettings {
    using Sink = PlanningClosure<void(PlanChangeLogLevel, const std::string &)>;
    using Filter = std::optional<std::vector<std::string>>;
    using Stored = std::tuple<PlanChangeLogLevel, Filter, Filter,
        std::optional<typename FieldCodec<Sink>::Stored>>;
    PlanChangeLogLevel level = PlanChangeLogLevel::Trace;
    std::optional<std::set<std::string>> rules, batches;
    std::optional<Sink> sink;
    Stored store(PlanningOwnerAccess &access) const {
        const auto filter = [](const auto &value) -> Filter {
            if (!value) return {};
            return std::vector<std::string>(value->begin(), value->end());
        };
        return {level, filter(rules), filter(batches),
            FieldCodec<std::optional<Sink>>::store(access, sink)};
    }
    static Stored store(PlanningOwnerAccess &access, const PlanningPlanChangeLogSettings &value) {
        return value.store(access);
    }
    static PlanChangeLogSettings read(PlanningOwnerAccess &access, const Stored &stored) {
        PlanChangeLogSettings result;
        result.level = std::get<0>(stored);
        const auto filter = [](const Filter &value) -> std::optional<std::set<std::string>> {
            if (!value) return {};
            return std::set<std::string>(value->begin(), value->end());
        };
        result.rules = filter(std::get<1>(stored));
        result.batches = filter(std::get<2>(stored));
        const auto sink = FieldRead<std::decay_t<decltype(std::get<3>(stored))>>::read(access, std::get<3>(stored));
        if (sink) result.sink = [callback=*sink](PlanChangeLogLevel level, const std::string &message) {
            callback(level, message);
        };
        return result;
    }
};
struct PlanningRuleExecutorSettings {
    using Provider = PlanningClosure<bool()>;
    using Stored = std::tuple<bool, std::optional<bool>, bool, PlanningPlanChangeLogSettings::Stored,
        std::optional<typename FieldCodec<Provider>::Stored>>;
    bool testing = false;
    std::optional<bool> full_validation;
    bool lightweight_validation = true;
    PlanningPlanChangeLogSettings plan_change_log;
    std::optional<Provider> lightweight_validation_provider;
    Stored store(PlanningOwnerAccess &access) const {
        return {testing, full_validation, lightweight_validation, plan_change_log.store(access),
            FieldCodec<std::optional<Provider>>::store(access, lightweight_validation_provider)};
    }
    static Stored store(PlanningOwnerAccess &access, const PlanningRuleExecutorSettings &value) {
        return value.store(access);
    }
    static RuleExecutorSettings read(PlanningOwnerAccess &access, const Stored &stored) {
        RuleExecutorSettings result;
        result.testing = std::get<0>(stored);
        result.full_validation = std::get<1>(stored);
        result.lightweight_validation = std::get<2>(stored);
        result.plan_change_log = PlanningPlanChangeLogSettings::read(access, std::get<3>(stored));
        const auto provider = FieldRead<std::decay_t<decltype(std::get<4>(stored))>>::read(access, std::get<4>(stored));
        if (provider) result.lightweight_validation_provider = [callback=*provider] { return callback(); };
        return result;
    }
};
} // namespace cspark::catalyst
