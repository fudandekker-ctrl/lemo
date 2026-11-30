// Apache Spark 4.0.1 PythonUDF.scala:PythonUDTF, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/expressions/python_udf.hpp"
namespace lemo::catalyst {
// Source PythonUDTFSelectedExpression: immutable graph metadata, not a child
// expression itself. TABLE argument nodes trace these selected expressions.
class PythonUDTFSelectedExpression final : public execution::PlanningHeapObject {
    struct GCArgs { cppgc::Member<const Expression> expression; std::optional<std::string> alias; };
    friend struct NodeFactory<PythonUDTFSelectedExpression>;
    static GCArgs prepare(PlanningOwnerAccess &access, Expression::Ptr expression, std::optional<std::string> alias = {}) {
        if (!expression) throw std::invalid_argument("null UDTF selected expression");
        return {access.member(expression), std::move(alias)};
    }
public:
    PythonUDTFSelectedExpression(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_({args.expression, std::move(args.alias)}) {}
    Expression::Ptr expression() const { return CurrentAccess::get().local(fields_.get<0>()); }
    const std::optional<std::string> &alias() const { return fields_.get<1>(); }
    bool equals(const PythonUDTFSelectedExpression &other) const {
        return alias() == other.alias() && expression()->fast_equals(*other.expression());
    }
    size_t hash_code() const { return expression()->hash_code() ^ (alias() ? std::hash<std::string>{}(*alias()) ^ 1 : 0); }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    const PlanningFields<cppgc::Member<const Expression>, std::optional<std::string>> fields_;
};
// Identity of a backend table-function definition. This is a metadata role,
// with no invocation API, connection, Python process or row representation.
class NativeTableFunction : public NativeFunctionDefinition {
public:
    bool equals(const NativeFunctionDefinition &other) const final {
        const auto *table = dynamic_cast<const NativeTableFunction *>(&other);
        return table && equals(*table);
    }
    virtual bool equals(const NativeTableFunction &) const = 0;
    virtual size_t hash_code() const = 0;
protected:
    explicit NativeTableFunction(PlanningOwnerAccess &access) noexcept : NativeFunctionDefinition(access) {}
};
class PythonUDTF final : public UnevaluableExpression<UserDefinedGenerator>, public PythonFuncExpression {
public:
    using AnalyzeResult = std::optional<std::vector<uint8_t>>;
    using PartitionColumnIndexes = std::optional<std::vector<int32_t>>;
private:
    using Base = UnevaluableExpression<UserDefinedGenerator>;
    using Fields = PlanningFields<std::string, cppgc::Member<const NativeTableFunction>,
        QualifiedNative<AnnotatedType>, AnalyzeResult, std::vector<cppgc::Member<const Expression>>,
        int32_t, bool, ExprId, PartitionColumnIndexes>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct NodeFactory<PythonUDTF>;
    static GCArgs prepare(PlanningOwnerAccess &, std::string, PlanningBorrow<const NativeTableFunction>,
        AnnotatedType, AnalyzeResult, Children, int32_t, bool, ExprId = ExprId::new_expr_id(), PartitionColumnIndexes = {});
public:
    PythonUDTF(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    const std::string &name() const override { return fields_.get<0>(); }
    PlanningBorrow<const NativeTableFunction> table_function() const { return CurrentAccess::get().local(fields_.get<1>()); }
    PlanningBorrow<const NativeFunctionDefinition> function() const override { return table_function(); }
    const AnnotatedType &schema() const { return fields_.get<2>().get(); }
    const AnalyzeResult &pickled_analyze_result() const { return fields_.get<3>(); }
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<4>()); }
    int32_t eval_type() const override { return fields_.get<5>(); }
    bool udf_deterministic() const override { return fields_.get<6>(); }
    ExprId result_id() const override { return fields_.get<7>(); }
    const PartitionColumnIndexes &partition_column_indexes() const { return fields_.get<8>(); }
    duckdb::LogicalType element_schema() const override { return schema().native_type; }
    TypeAnnotationsPtr element_schema_annotations() const override { return schema().annotations; }
    bool nullable() const override { return true; }
    bool deterministic() const override;
    std::string node_name() const override { return "PythonUDTF"; }
    std::string simple_string(int32_t = 25) const override;
    std::string sql() const override;
    std::string arg_string(int32_t) const override { return name(); }
    std::string code_arguments() const override { return simple_string(); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
protected:
    Ptr copy_with_children(Children) const override;
    Ptr compute_canonicalized() const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const Fields fields_;
};
} // namespace lemo::catalyst
