#pragma once
#include "cspark/native_planning/planning_connection.hpp"
#include "cspark/catalyst/trees/planning_fields.hpp"
#include "cspark/catalyst/optimizer/special_datetime_values.hpp"
#include <duckdb.hpp>
namespace cspark {
class NativeSpecialDatetimeConverter final : public catalyst::SpecialDatetimeValueConverter {
    using Fields = catalyst::PlanningFields<catalyst::QualifiedNative<NativePlanningConnection>>;
    struct GCArgs {
        Fields fields;
        explicit GCArgs(Fields &&value) noexcept : fields(std::move(value)) {}
        GCArgs(GCArgs &&) noexcept = default;
        GCArgs(const GCArgs &) = delete;
    };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<NativeSpecialDatetimeConverter>;
    static Prepared prepare(catalyst::PlanningOwnerAccess &, NativePlanningConnection connection) {
        if (!connection || !connection.get()->context) throw std::invalid_argument("special datetime conversion requires live native owner");
        return {GCArgs(Fields(std::make_tuple(catalyst::qualify_native(std::move(connection)))))};
    }
public:
    NativeSpecialDatetimeConverter(catalyst::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : catalyst::SpecialDatetimeValueConverter(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { catalyst::SpecialDatetimeValueConverter::Trace(visitor); fields_.Trace(visitor); }
    std::optional<duckdb::Value> convert(const execution::PlanningBorrow<const catalyst::Cast> &) const override;
private:
    const Fields fields_;
    std::shared_ptr<duckdb::Connection> connection() const { return fields_.get<0>().get().get(); }
};
} // namespace cspark
