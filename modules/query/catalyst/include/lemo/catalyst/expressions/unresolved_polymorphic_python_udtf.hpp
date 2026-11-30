// Apache Spark 4.0.1 PythonUDF.scala:UnresolvedPolymorphicPythonUDTF.
// Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache 2.0.
#pragma once
#include "lemo/catalyst/expressions/python_udtf.hpp"
#include "lemo/catalyst/trees/planning_callable.hpp"
namespace lemo::catalyst {
class PythonUDTFAnalyzeResult;
// The callback returns analysis metadata only. It retains traced planning
// captures, never a connection, Python worker or local-computation evaluator.
class UnresolvedPolymorphicPythonUDTF final
    : public UnevaluableExpression<UserDefinedGenerator>, public PythonFuncExpression {
public:
    using ResolveElementMetadata = PlanningClosure<PlanningBorrow<const PythonUDTFAnalyzeResult>(
        PlanningBorrow<const NativeTableFunction>, const Children &)>;
private:
    using Base = UnevaluableExpression<UserDefinedGenerator>;
    using StoredResolver = FieldCodec<ResolveElementMetadata>::Stored;
    using Fields = PlanningFields<std::string, cppgc::Member<const NativeTableFunction>,
        std::vector<cppgc::Member<const Expression>>, int32_t, bool, StoredResolver, ExprId>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct NodeFactory<UnresolvedPolymorphicPythonUDTF>;
    static GCArgs prepare(PlanningOwnerAccess &, std::string, PlanningBorrow<const NativeTableFunction>,
        Children, int32_t, bool, ResolveElementMetadata, ExprId = ExprId::new_expr_id());
public:
    UnresolvedPolymorphicPythonUDTF(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    const std::string &name() const override { return fields_.get<0>(); }
    PlanningBorrow<const NativeTableFunction> table_function() const { return CurrentAccess::get().local(fields_.get<1>()); }
    PlanningBorrow<const NativeFunctionDefinition> function() const override { return table_function(); }
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<2>()); }
    int32_t eval_type() const override { return fields_.get<3>(); }
    bool udf_deterministic() const override { return fields_.get<4>(); }
    ResolveElementMetadata resolve_element_metadata() const {
        auto access = CurrentAccess::get();
        return FieldRead<StoredResolver>::read(access, fields_.get<5>());
    }
    ExprId result_id() const override { return fields_.get<6>(); }
    bool resolved() const override { return false; }
    bool nullable() const override { return true; }
    bool deterministic() const override;
    duckdb::LogicalType element_schema() const override { throw std::logic_error("unresolved polymorphic UDTF: elementSchema"); }
    TypeAnnotationsPtr element_schema_annotations() const override { throw std::logic_error("unresolved polymorphic UDTF: elementSchema"); }
    std::string node_name() const override { return "UnresolvedPolymorphicPythonUDTF"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"name", quote_json(name())}}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const Fields fields_;
};
} // namespace lemo::catalyst
