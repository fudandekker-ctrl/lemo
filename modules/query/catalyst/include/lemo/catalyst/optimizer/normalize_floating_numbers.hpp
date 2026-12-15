// C++ adaptation of Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// NormalizeFloatingNumbers.scala:61-164. Query-owned backend collaborators.
#pragma once
#include "lemo/catalyst/analysis/planning_native_error.hpp"
#include "lemo/catalyst/trees/planning_callable.hpp"
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/expressions/normalize_nan_and_zero.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/default_literal_factory.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include <functional>
#include <stdexcept>
namespace lemo::catalyst {
class UnsupportedNormalizeFloatingNumbersPath : public std::runtime_error, public PlanningNativeError<UnsupportedNormalizeFloatingNumbersPath> {
public:
    using std::runtime_error::runtime_error;
};
template<> struct NativeQualification<UnsupportedNormalizeFloatingNumbersPath> {
    static UnsupportedNormalizeFloatingNumbersPath prepare(UnsupportedNormalizeFloatingNumbersPath value) { return value; }
    // This exact error owns only standard native diagnostic strings/maps.
    static void validate(const UnsupportedNormalizeFloatingNumbersPath &) {}
};

struct NormalizeFloatingNumbersBindings {
    DefaultLiteralFactory default_literal;
    PlanningClosure<PlanningBorrow<const CreateNamedStruct>(const PlanningBorrow<const CreateNamedStruct> &)> bind_named_struct;
    PlanningClosure<PlanningBorrow<const BinaryComparison>(const PlanningBorrow<const BinaryComparison> &)> bind_comparison;
    PlanningClosure<PlanningBorrow<const NormalizeNaNAndZero>(const PlanningBorrow<const NormalizeNaNAndZero> &)> bind_normalize;
    // Generic Struct decomposition can evaluate its input once per field.
    // The native owner must qualify that evaluation/layout contract separately;
    // having a named-struct binder alone does not authorize this source branch.
    PlanningClosure<bool(const Expression::Ptr &)> qualify_struct_decomposition;
};
class NormalizeFloatingNumbersBindingsStored {
    friend struct FieldCodec<NormalizeFloatingNumbersBindings>;
    friend struct FieldRead<NormalizeFloatingNumbersBindingsStored>;
    using S0 = typename FieldCodec<decltype(NormalizeFloatingNumbersBindings::default_literal)>::Stored;
    using S1 = typename FieldCodec<decltype(NormalizeFloatingNumbersBindings::bind_named_struct)>::Stored;
    using S2 = typename FieldCodec<decltype(NormalizeFloatingNumbersBindings::bind_comparison)>::Stored;
    using S3 = typename FieldCodec<decltype(NormalizeFloatingNumbersBindings::bind_normalize)>::Stored;
    using S4 = typename FieldCodec<decltype(NormalizeFloatingNumbersBindings::qualify_struct_decomposition)>::Stored;
    using Fields = PlanningFields<S0, S1, S2, S3, S4>;
    explicit NormalizeFloatingNumbersBindingsStored(std::tuple<S0, S1, S2, S3, S4> &&values) noexcept : fields_(std::move(values)) {}
public:
    NormalizeFloatingNumbersBindingsStored(NormalizeFloatingNumbersBindingsStored &&) noexcept = default;
    NormalizeFloatingNumbersBindingsStored(const NormalizeFloatingNumbersBindingsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<NormalizeFloatingNumbersBindingsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const NormalizeFloatingNumbersBindingsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const NormalizeFloatingNumbersBindingsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<NormalizeFloatingNumbersBindings> {
    using Stored = NormalizeFloatingNumbersBindingsStored;
    static Stored store(PlanningOwnerAccess &access, NormalizeFloatingNumbersBindings value) {
        return Stored({FieldCodec<decltype(NormalizeFloatingNumbersBindings::default_literal)>::store(access, std::move(value.default_literal)),
            FieldCodec<decltype(NormalizeFloatingNumbersBindings::bind_named_struct)>::store(access, std::move(value.bind_named_struct)),
            FieldCodec<decltype(NormalizeFloatingNumbersBindings::bind_comparison)>::store(access, std::move(value.bind_comparison)),
            FieldCodec<decltype(NormalizeFloatingNumbersBindings::bind_normalize)>::store(access, std::move(value.bind_normalize)),
            FieldCodec<decltype(NormalizeFloatingNumbersBindings::qualify_struct_decomposition)>::store(access, std::move(value.qualify_struct_decomposition))});
    }
};
template<> struct FieldRead<NormalizeFloatingNumbersBindingsStored> {
    using Local = NormalizeFloatingNumbersBindings;
    static decltype(NormalizeFloatingNumbersBindings::default_literal) default_literal(
        PlanningOwnerAccess &access, const NormalizeFloatingNumbersBindingsStored &value) {
        return FieldRead<typename FieldCodec<decltype(NormalizeFloatingNumbersBindings::default_literal)>::Stored>::read(
            access, value.fields_.get<0>());
    }
    static decltype(NormalizeFloatingNumbersBindings::bind_named_struct) named_struct(
        PlanningOwnerAccess &access, const NormalizeFloatingNumbersBindingsStored &value) {
        return FieldRead<typename FieldCodec<decltype(NormalizeFloatingNumbersBindings::bind_named_struct)>::Stored>::read(
            access, value.fields_.get<1>());
    }
    static Local read(PlanningOwnerAccess &access, const NormalizeFloatingNumbersBindingsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(NormalizeFloatingNumbersBindings::default_literal)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(NormalizeFloatingNumbersBindings::bind_named_struct)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(NormalizeFloatingNumbersBindings::bind_comparison)>::Stored>::read(access, value.fields_.get<2>()),
            FieldRead<typename FieldCodec<decltype(NormalizeFloatingNumbersBindings::bind_normalize)>::Stored>::read(access, value.fields_.get<3>()),
            FieldRead<typename FieldCodec<decltype(NormalizeFloatingNumbersBindings::qualify_struct_decomposition)>::Stored>::read(access, value.fields_.get<4>())};
    }
};

class NormalizeFloatingNumbers final : public Rule<LogicalPlan> {
public:
private:
    struct GCArgs { std::string name; std::tuple<NormalizeFloatingNumbersBindingsStored> fields; };
    friend struct NodeFactory<NormalizeFloatingNumbers>;
    static GCArgs prepare(PlanningOwnerAccess &access, NormalizeFloatingNumbersBindings bindings = {}) {
        auto name = std::string("org.apache.spark.sql.catalyst.optimizer.NormalizeFloatingNumbers");

        return {std::move(name), {FieldCodec<NormalizeFloatingNumbersBindings>::store(access, std::move(bindings))}};
    }
public:
    NormalizeFloatingNumbers(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    LogicalPlan::Ptr apply(const LogicalPlan::Ptr &) const override;
    Expression::Ptr normalize(const Expression::Ptr &) const;
private:
    static bool need_normalize(const Expression::Ptr &);
    static bool need_normalize_type(const duckdb::LogicalType &);
    NormalizeFloatingNumbersBindings bindings() const { auto access = CurrentAccess::get(); return FieldRead<NormalizeFloatingNumbersBindingsStored>::read(access, fields_.get<0>()); }
    PlanningFields<NormalizeFloatingNumbersBindingsStored> fields_;
};
} // namespace lemo::catalyst
