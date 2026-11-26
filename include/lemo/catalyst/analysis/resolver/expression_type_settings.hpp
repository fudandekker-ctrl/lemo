// Query-native adaptation of the fixed source expression resolver collaborators.
#pragma once
#include "lemo/catalyst/analysis/resolver/type_coercion_resolver.hpp"
namespace lemo::catalyst {
struct ExpressionTypeSettings {
    TimezoneAwareExpressionResolver::ZoneProvider zone;
    TimezoneAwareExpressionResolver::BindNativeCast bind_cast;
    TypeCoercionResolver::Transformations transformations;
    TypeCoercionResolver::ApplyDefault apply_default;
    TypeCoercionResolver::Transformation bind_expression;
    bool ansi_enabled = true;
};
class ExpressionTypeSettingsStored {
    friend struct FieldCodec<ExpressionTypeSettings>;
    friend struct FieldRead<ExpressionTypeSettingsStored>;
    using S0 = typename FieldCodec<decltype(ExpressionTypeSettings::zone)>::Stored;
    using S1 = typename FieldCodec<decltype(ExpressionTypeSettings::bind_cast)>::Stored;
    using S2 = typename FieldCodec<decltype(ExpressionTypeSettings::transformations)>::Stored;
    using S3 = typename FieldCodec<decltype(ExpressionTypeSettings::apply_default)>::Stored;
    using S4 = typename FieldCodec<decltype(ExpressionTypeSettings::bind_expression)>::Stored;
    using Fields = PlanningFields<S0, S1, S2, S3, S4, bool>;
    explicit ExpressionTypeSettingsStored(std::tuple<S0, S1, S2, S3, S4, bool> &&values) noexcept : fields_(std::move(values)) {}
public:
    ExpressionTypeSettingsStored(const ExpressionTypeSettingsStored &) = default;
    ExpressionTypeSettingsStored(ExpressionTypeSettingsStored &&) noexcept = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<ExpressionTypeSettingsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const ExpressionTypeSettingsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const ExpressionTypeSettingsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<ExpressionTypeSettings> {
    using Stored = ExpressionTypeSettingsStored;
    static Stored store(PlanningOwnerAccess &access, ExpressionTypeSettings value) {
        return Stored({FieldCodec<decltype(value.zone)>::store(access, std::move(value.zone)),
            FieldCodec<decltype(value.bind_cast)>::store(access, std::move(value.bind_cast)),
            FieldCodec<decltype(value.transformations)>::store(access, std::move(value.transformations)),
            FieldCodec<decltype(value.apply_default)>::store(access, std::move(value.apply_default)),
            FieldCodec<decltype(value.bind_expression)>::store(access, std::move(value.bind_expression)), value.ansi_enabled});
    }
};
template<> struct FieldRead<ExpressionTypeSettingsStored> {
    using Local = ExpressionTypeSettings;
    static Local read(PlanningOwnerAccess &access, const ExpressionTypeSettingsStored &value) {
        value.pin_into(access);
        return {FieldRead<ExpressionTypeSettingsStored::S0>::read(access, value.fields_.get<0>()),
            FieldRead<ExpressionTypeSettingsStored::S1>::read(access, value.fields_.get<1>()),
            FieldRead<ExpressionTypeSettingsStored::S2>::read(access, value.fields_.get<2>()),
            FieldRead<ExpressionTypeSettingsStored::S3>::read(access, value.fields_.get<3>()),
            FieldRead<ExpressionTypeSettingsStored::S4>::read(access, value.fields_.get<4>()), value.fields_.get<5>()};
    }
};
} // namespace lemo::catalyst
