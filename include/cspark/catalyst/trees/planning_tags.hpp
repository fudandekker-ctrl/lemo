#pragma once
#include "cspark/catalyst/trees/planning_fields.hpp"
#include <map>
#include <memory>
#include <string>
#include <typeinfo>

namespace cspark::catalyst {
template<class T> struct TreeNodeTag { std::string name; };
template<class Local, class Enable = void> struct TagCodec;
template<class T> struct TagCodec<execution::PlanningBorrow<T>> {
    using Stored = cppgc::Member<T>;
    static Stored prepare(execution::PlanningOwnerAccess &access, const execution::PlanningBorrow<T> &value) { return access.member(value); }
    static execution::PlanningBorrow<T> read(execution::PlanningOwnerAccess &access, const Stored &value) { return access.local(value); }
    static void trace(cppgc::Visitor *visitor, const Stored &value) { visitor->Trace(value); }
    static Stored copy(const Stored &value) { return value; }
};
template<class T> struct TagCodec<std::vector<T>> {
    using Element = TagCodec<T>;
    using Stored = std::vector<typename Element::Stored>;
    static Stored prepare(execution::PlanningOwnerAccess &access, const std::vector<T> &values) {
        Stored result; result.reserve(values.size());
        for (const auto &value : values) result.push_back(Element::prepare(access, value));
        return result;
    }
    static std::vector<T> read(execution::PlanningOwnerAccess &access, const Stored &values) {
        std::vector<T> result; result.reserve(values.size());
        for (const auto &value : values) result.push_back(Element::read(access, value));
        return result;
    }
    static void trace(cppgc::Visitor *visitor, const Stored &values) { for (const auto &value : values) Element::trace(visitor, value); }
    static Stored copy(const Stored &values) {
        Stored result; result.reserve(values.size());
        for (const auto &value : values) result.push_back(Element::copy(value));
        return result;
    }
};
template<class T> struct TagCodec<T, std::enable_if_t<std::is_arithmetic_v<T> || std::is_enum_v<T> || std::is_same_v<T,std::string> || std::is_same_v<T,std::monostate>>> {
    using Stored = T;
    static Stored prepare(execution::PlanningOwnerAccess &, const T &value) { return value; }
    static T read(execution::PlanningOwnerAccess &, const Stored &value) { return value; }
    static void trace(cppgc::Visitor *, const Stored &) {}
    static Stored copy(const Stored &value) { return value; }
};
class PlanningTagEntry {
public:
    virtual ~PlanningTagEntry() = default;
    virtual void Trace(cppgc::Visitor *) const = 0;
    virtual std::unique_ptr<PlanningTagEntry> clone() const = 0;
};
template<class Local> class TypedPlanningTagEntry final : public PlanningTagEntry {
    using Codec = TagCodec<Local>;
public:
    explicit TypedPlanningTagEntry(typename Codec::Stored value) : fields_(std::make_tuple(std::move(value))) {}
    Local read(execution::PlanningOwnerAccess &access) const { return Codec::read(access, fields_.template get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { Codec::trace(visitor, fields_.template get<0>()); }
    std::unique_ptr<PlanningTagEntry> clone() const override {
        return std::make_unique<TypedPlanningTagEntry>(Codec::copy(fields_.template get<0>()));
    }
private:
    PlanningFields<typename Codec::Stored> fields_;
};
using PlanningTagMap = std::map<std::string, std::unique_ptr<PlanningTagEntry>>;
}
