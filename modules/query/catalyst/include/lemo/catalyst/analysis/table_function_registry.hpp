// Apache Spark 4.0.1 FunctionRegistry.scala:1042-1066, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/analysis/function_registry.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
namespace lemo::catalyst {
// Same registry mechanism as scalar functions; builders return permanent LPs,
// not rows, executable callbacks or another catalog authority.
class TableFunctionRegistry : public execution::PlanningHeapObject,
        public virtual FunctionRegistryBase<LogicalPlan::Ptr> {
public:
    using TableFunctionBuilder = FunctionBuilder;
    virtual PlanningBorrow<const TableFunctionRegistry> clone() const {
        throw std::logic_error("TableFunctionRegistry clone not supported");
    }
    void Trace(cppgc::Visitor *visitor) const override {
        PlanningHeapObject::Trace(visitor); FunctionRegistryBase<LogicalPlan::Ptr>::Trace(visitor);
    }
protected:
    explicit TableFunctionRegistry(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class SimpleTableFunctionRegistry : public TableFunctionRegistry,
        public SimpleFunctionRegistryBase<LogicalPlan::Ptr> {
    struct GCArgs { RegistryGCArgs base; };
    friend struct NodeFactory<SimpleTableFunctionRegistry>;
    static GCArgs prepare(PlanningOwnerAccess &access, WarningSink warning = {}) {
        return {prepare_base(access, std::move(warning))};
    }
public:
    SimpleTableFunctionRegistry(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : SimpleTableFunctionRegistry(access, std::move(args.base)) {}
    void Trace(cppgc::Visitor *visitor) const override {
        TableFunctionRegistry::Trace(visitor); SimpleFunctionRegistryBase<LogicalPlan::Ptr>::Trace(visitor);
    }
    PlanningBorrow<const TableFunctionRegistry> clone() const override {
        auto access = CurrentAccess::get();
        auto result = NodeFactory<SimpleTableFunctionRegistry>::make(access, warning_sink());
        for (const auto &entry : fields_.get<0>())
            result->internal_register_function(local_key(entry.first),
                access.local(entry.second.first), access.local(entry.second.second));
        return result;
    }
protected:
    SimpleTableFunctionRegistry(PlanningOwnerAccess &access, RegistryGCArgs &&base) noexcept
        : TableFunctionRegistry(access), SimpleFunctionRegistryBase(std::move(base)) {}
};
class EmptyTableFunctionRegistry final : public TableFunctionRegistry,
        public EmptyFunctionRegistryBase<LogicalPlan::Ptr> {
    struct GCArgs {};
    friend struct NodeFactory<EmptyTableFunctionRegistry>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    EmptyTableFunctionRegistry(PlanningOwnerAccess &access, GCArgs &&) noexcept : TableFunctionRegistry(access) {}
    void Trace(cppgc::Visitor *visitor) const override { TableFunctionRegistry::Trace(visitor); }
    static PlanningBorrow<const EmptyTableFunctionRegistry> instance() {
        auto access = CurrentAccess::get();
        return access.host_service<EmptyTableFunctionRegistry>("analysis.empty_table_function_registry",
            [](PlanningOwnerAccess &owner) { return NodeFactory<EmptyTableFunctionRegistry>::make(owner); });
    }
    PlanningBorrow<const TableFunctionRegistry> clone() const override { return instance(); }
};
} // namespace lemo::catalyst
