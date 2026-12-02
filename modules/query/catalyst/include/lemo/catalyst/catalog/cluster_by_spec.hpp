// Spark 4.0.1 catalog/interface.scala:271–365; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/connector/expressions/expression.hpp"
#include "lemo/catalyst/plans/plan_schema.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
namespace lemo::catalyst {
class ClusterBySpec final : public execution::PlanningHeapObject {
    using Stored = std::vector<cppgc::Member<const connector::NamedReference>>;
    struct GCArgs { std::tuple<Stored> fields; }; friend struct NodeFactory<ClusterBySpec>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<PlanningBorrow<const connector::NamedReference>> names) {
        Stored values; for (auto name : names) { if (!name) throw std::invalid_argument("null clustering reference"); values.push_back(access.member(name)); } return {{std::move(values)}};
    }
public:
    using Ptr = PlanningBorrow<const ClusterBySpec>;
    using ParseIdentifier = std::function<std::vector<std::string>(const std::string &)>;
    ClusterBySpec(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    auto column_names() const { return member_view(fields_.get<0>()); }
    std::string to_json() const;
    std::string to_string() const { return to_json(); }
    bool equals(const ClusterBySpec &other) const { const auto lhs = column_names(), rhs = other.column_names(); if (lhs.size() != rhs.size()) return false; for (size_t i = 0; i < lhs.size(); ++i) if (!lhs[i]->equals(*rhs[i])) return false; return true; }
    size_t hash_code() const { size_t hash = 0; for (auto name : column_names()) hash = hash * 31U + name->hash_code(); return hash; }
    static Ptr from_property(PlanningOwnerAccess &, const std::string &);
    static std::pair<std::string, std::string> to_property(PlanningOwnerAccess &, const PlanSchema &, Ptr, const FieldNameEquality &);
    static std::pair<std::string, std::string> to_property_without_validation(Ptr spec) {
        if (!spec) throw std::invalid_argument("missing cluster specification"); return {"clusteringColumns", spec->to_json()};
    }
    static Ptr normalize(PlanningOwnerAccess &, const PlanSchema &, Ptr, const FieldNameEquality &);
    static Ptr extract_cluster_by_spec(PlanningOwnerAccess &, const std::vector<PlanningBorrow<const connector::Transform>> &);
    static PlanningBorrow<const connector::Transform> extract_cluster_by_transform(PlanningOwnerAccess &, const PlanSchema &, Ptr, const FieldNameEquality &);
    // The frontend/native parser supplies multipart identifier parsing. This
    // metadata helper does not install another Spark/SQL parser in Catalyst.
    static Ptr from_column_names(PlanningOwnerAccess &, const std::vector<std::string> &, const ParseIdentifier &);
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private: PlanningFields<Stored> fields_;
};
} // namespace lemo::catalyst
