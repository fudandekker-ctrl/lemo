#pragma once
#include "lemo/execution/spark_plan.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"

namespace lemo::execution {
// Spark 4.0.1 / 29434ea: SparkStrategies.singleRowRdd and RDDScanExec.
// This bounded entry implements only the OneRowRelation strategy. Arbitrary
// runtime RDDs, streaming scans, ordering and partitioning overrides are absent.
class RDDScanExec final : public LeafExecNode {
    using GCArgs = GCBase;
    friend struct catalyst::NodeFactory<RDDScanExec>;
    static GCArgs prepare(PlanningOwnerAccess &access) { return prepare_base(access); }
public:
    RDDScanExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafExecNode(access, std::move(args)) {}
    JsonFields json_fields() const override { return {}; }
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "Scan OneRowRelation"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("OneRowRelation RDDScan is a leaf");
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<RDDScanExec>::make(access);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("OneRowRelation RDDScan has no expressions");
        return copy_with_children({});
    }
    bool same_parameters(const SparkPlan &) const override { return true; }
    size_t parameter_hash() const override { return 1; }
    PlanningRDD::Ptr do_execute() const override {
        return rdd_backend()->one_row(catalyst::CurrentAccess::get().cast<const RDDScanExec>(self()));
    }
};
} // namespace lemo::execution
