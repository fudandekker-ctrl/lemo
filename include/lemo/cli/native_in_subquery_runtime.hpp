#pragma once
#include "lemo/cli/native_subquery_result.hpp"
#include "lemo/execution/in_subquery_exec.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
namespace lemo {
// Actual transport publication is a required managed capability, never an
// alias for a local result. No production broadcaster is supplied here.
class SubqueryBroadcastPublisher : public execution::PlanningHeapObject {
protected:
    explicit SubqueryBroadcastPublisher(execution::PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    using Ptr = execution::PlanningBorrow<const SubqueryBroadcastPublisher>;
    virtual execution::SubqueryResultBroadcast::Ptr publish(execution::CollectedSubqueryResult::Ptr) const = 0;
};
class NativeInSubqueryRuntime final : public execution::InSubqueryRuntime {
    using GCArgs = std::tuple<catalyst::QualifiedNative<NativePlanningConnection>, cppgc::Member<const SubqueryBroadcastPublisher>>;
    friend struct catalyst::NodeFactory<NativeInSubqueryRuntime>;
    static GCArgs prepare(execution::PlanningOwnerAccess &access, NativePlanningConnection connection,
            SubqueryBroadcastPublisher::Ptr publisher = {}) {
        return {catalyst::qualify_native(std::move(connection)),access.member(publisher)};
    }
public:
    NativeInSubqueryRuntime(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : InSubqueryRuntime(access), fields_(std::move(args)) {}
    void Trace(cppgc::Visitor *visitor) const override { InSubqueryRuntime::Trace(visitor); fields_.Trace(visitor); }
    execution::PlanningBorrow<const catalyst::CreateNamedStruct> bind_row_value(
            execution::PlanningBorrow<const catalyst::CreateNamedStruct> row) const override {
        if (!row) throw std::invalid_argument("native IN row binding requires its actual constructor");
        CatalystExpressionCompiler compiler(*connection().get(), catalyst::AttributeSeq(std::vector<catalyst::AttributePtr>{}));
        return compiler.bind_named_struct(row);
    }
    execution::CollectedSubqueryResult::Ptr select_values(execution::CollectedSubqueryResult::Ptr rows,
            const duckdb::LogicalType &type, bool multi) const override {
        if (!rows) throw std::invalid_argument("missing collected subquery rows");
        const auto &types = rows->types();
        if (multi) {
            if (type.id() != duckdb::LogicalTypeId::STRUCT || duckdb::StructType::GetChildCount(type) != types.size())
                throw std::invalid_argument("subquery row value width differs from child type");
            for (size_t i=0;i<types.size();++i)
                if (!types[i].EqualsIncludingCollation(duckdb::StructType::GetChildType(type,i)))
                    throw std::invalid_argument("subquery row value type differs from child type");
            return rows;
        }
        if (types.empty() || !types[0].EqualsIncludingCollation(type))
            throw std::invalid_argument("subquery column zero differs from child type");
        if (types.size() == 1) return rows;
        auto access = catalyst::CurrentAccess::get();
        auto attrs = attributes(types);
        auto local = catalyst::NodeFactory<catalyst::LocalRelation>::make(access,attrs,rows->data());
        auto project = catalyst::NodeFactory<catalyst::Project>::make(access,
            catalyst::Project::ProjectList{attrs[0]},local);
        auto evaluator = catalyst::NodeFactory<NativeLocalRelationEvaluator>::make(access,connection());
        return catalyst::NodeFactory<execution::CollectedSubqueryResult>::make(access,evaluator->project(*project,*local));
    }
    execution::SubqueryResultBroadcast::Ptr broadcast(execution::CollectedSubqueryResult::Ptr values) const override {
        auto publisher = catalyst::CurrentAccess::get().local(fields_.get<1>());
        if (!publisher) throw std::logic_error("actual subquery broadcast publisher unavailable");
        return publisher->publish(values);
    }
    execution::PlanningBorrow<const catalyst::InSet> make_in_set(catalyst::Expression::Ptr child,
            execution::CollectedSubqueryResult::Ptr values) const override {
        auto access = catalyst::CurrentAccess::get();
        if (!child || !values) throw std::invalid_argument("membership requires actual child and completed values");
        auto scalar = values;
        if (values->types().size() > 1) {
            (void)select_values(values,child->data_type(),true);
            auto attrs = attributes(values->types());
            catalyst::Expression::Children args;
            const auto type = child->data_type();
            for (size_t i=0;i<attrs.size();++i) {
                args.push_back(catalyst::NodeFactory<catalyst::Literal>::make(access,
                    duckdb::Value(duckdb::StructType::GetChildName(type,i).GetIdentifierName())));
                args.push_back(attrs[i]);
            }
            CatalystExpressionCompiler compiler(*connection().get(),catalyst::AttributeSeq(attrs));
            auto row = compiler.bind_named_struct(catalyst::NodeFactory<catalyst::CreateNamedStruct>::make(access,args));
            auto local = catalyst::NodeFactory<catalyst::LocalRelation>::make(access,attrs,values->data());
            auto alias = catalyst::NodeFactory<catalyst::Alias>::make(access,row,"subquery_row");
            auto project = catalyst::NodeFactory<catalyst::Project>::make(access,catalyst::Project::ProjectList{alias},local);
            auto evaluator = catalyst::NodeFactory<NativeLocalRelationEvaluator>::make(access,connection());
            scalar = catalyst::NodeFactory<execution::CollectedSubqueryResult>::make(access,evaluator->project(*project,*local));
        }
        if (scalar->types().size() != 1 || !scalar->types()[0].EqualsIncludingCollation(child->data_type()))
            throw std::invalid_argument("subquery membership values differ from child type");
        // One finite result-to-InSet boundary, corresponding to source
        // result.toSet. SQL comparison/hash and row construction remain native.
        std::vector<duckdb::Value> constants;
        native_subquery_result_data(*scalar)->for_each_chunk([&](const duckdb::DataChunk &batch) {
            for (duckdb::idx_t i=0;i<batch.size();++i) constants.push_back(batch.GetValue(0,i));
        });
        auto inset = catalyst::NodeFactory<catalyst::InSet>::make(access,child,catalyst::LiteralValueSet(std::move(constants)));
        CatalystExpressionCompiler compiler(*connection().get(),catalyst::AttributeSeq(std::vector<catalyst::AttributePtr>{}));
        return compiler.bind_in_set(inset);
    }
private:
    NativePlanningConnection connection() const { return fields_.get<0>().get(); }
    static catalyst::LogicalPlan::Attributes attributes(const duckdb::vector<duckdb::LogicalType> &types) {
        auto access = catalyst::CurrentAccess::get(); catalyst::LogicalPlan::Attributes attrs;
        for (size_t i=0;i<types.size();++i)
            attrs.push_back(catalyst::NodeFactory<catalyst::AttributeReference>::make(access,"subquery_"+std::to_string(i),types[i]));
        return attrs;
    }
    catalyst::PlanningFields<catalyst::QualifiedNative<NativePlanningConnection>, cppgc::Member<const SubqueryBroadcastPublisher>> fields_;
};
} // namespace lemo
