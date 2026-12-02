// Apache Spark 4.0.1 pythonLogicalOperators.scala:233-314, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/expressions/python_udf.hpp"
#include "lemo/catalyst/expressions/python_udtf.hpp"
#include "lemo/catalyst/plans/logical/udtf.hpp"
namespace lemo::catalyst {
// Permanent logical descriptors, not a Python process or a local evaluator.
// pythonLogicalOperators.scala:31-48. Planning only; no Pandas runner.
class FlatMapGroupsInPandas final : public UnaryNode {
    using StoredAttributes = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<StoredAttributes, cppgc::Member<const Expression>, StoredAttributes> fields;
    };
    friend struct NodeFactory<FlatMapGroupsInPandas>;
    static GCArgs prepare(PlanningOwnerAccess &access, Attributes grouping, Expression::Ptr function,
            Attributes output, Ptr child) {
        if (!function) throw std::invalid_argument("FlatMapGroupsInPandas requires function expression");
        StoredAttributes group_fields, output_fields;
        for (const auto &attribute : grouping) {
            if (!attribute) throw std::invalid_argument("missing Pandas grouping attribute");
            group_fields.push_back(access.member(attribute));
        }
        for (const auto &attribute : output) {
            if (!attribute) throw std::invalid_argument("missing Pandas output attribute");
            output_fields.push_back(access.member(attribute));
        }
        return {capture_origin(), UnaryLike<LogicalPlan>::prepare_children(access, {child}),
            {std::move(group_fields), access.member(function), std::move(output_fields)}};
    }
public:
    FlatMapGroupsInPandas(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Attributes grouping_attributes() const {
        auto access = CurrentAccess::get(); return FieldRead<StoredAttributes>::read(access, fields_.get<0>());
    }
    Expression::Ptr function_expr() const { return CurrentAccess::get().local(fields_.get<1>()); }
    Attributes output() const override {
        auto access = CurrentAccess::get(); return FieldRead<StoredAttributes>::read(access, fields_.get<2>());
    }
    AttributeSet produced_attributes() const override {
        const auto attributes = output(); return AttributeSet::from_expressions({attributes.begin(), attributes.end()});
    }
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "FlatMapGroupsInPandas"; }
    std::string arg_string(int32_t limit) const override { return function_expr()->simple_string(limit); }
    std::string code_arguments() const override {
        const auto attributes_code = [](const Attributes &attributes) {
            std::string text = "[";
            for (const auto &attribute : attributes) { if (text.size() > 1) text += ','; text += attribute->as_code(); }
            return text + ']';
        };
        return attributes_code(grouping_attributes()) + ',' + function_expr()->as_code() + ',' + attributes_code(output()) + ',' + child()->as_code();
    }
    JsonFields json_fields() const override {
        const auto attributes_json = [](const Attributes &attributes) {
            std::string text = "[";
            for (const auto &attribute : attributes) { if (text.size() > 1) text += ','; text += attribute->to_json(); }
            return text + ']';
        };
        return {{"groupingAttributes", attributes_json(grouping_attributes())}, {"functionExpr", function_expr()->to_json()},
            {"output", attributes_json(output())}, {"child", child()->to_json()}};
    }
protected:
    Expressions expression_arguments() const override {
        const auto grouping = grouping_attributes(), result = output();
        Expressions expressions(grouping.begin(), grouping.end());
        expressions.push_back(function_expr());
        expressions.insert(expressions.end(), result.begin(), result.end());
        return expressions;
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        const auto count = grouping_attributes().size();
        if (expressions.size() != count + 1 + output().size())
            throw std::invalid_argument("FlatMapGroupsInPandas expression arity");
        auto access = CurrentAccess::get();
        Attributes grouping, result;
        for (size_t i = 0; i < expressions.size(); ++i) {
            if (i == count) continue;
            const auto attribute = access.cast<const Attribute>(expressions[i]);
            if (!attribute) throw std::invalid_argument("FlatMapGroupsInPandas requires Attribute fields");
            (i < count ? grouping : result).push_back(attribute);
        }
        return NodeFactory<FlatMapGroupsInPandas>::make(access, std::move(grouping), expressions[count], std::move(result), child());
    }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<FlatMapGroupsInPandas>::make(access, grouping_attributes(), function_expr(), output(), children.at(0));
    }
    bool same_parameters(const LogicalPlan &other) const override {
        const auto &pandas = static_cast<const FlatMapGroupsInPandas &>(other);
        if (grouping_attributes().size() != pandas.grouping_attributes().size() ||
                output().size() != pandas.output().size()) return false;
        const auto fields = expression_arguments(), other_fields = pandas.expression_arguments();
        for (size_t i = 0; i < fields.size(); ++i)
            if (!fields[i]->fast_equals(*other_fields[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = grouping_attributes().size() ^ (output().size() << 1);
        for (const auto &field : expression_arguments())
            hash ^= field->hash_code() + 0x9e3779b9 + (hash << 6) + (hash >> 2);
        return hash;
    }
private:
    PlanningFields<StoredAttributes, cppgc::Member<const Expression>, StoredAttributes> fields_;
};
class BaseEvalPython : public UnaryNode {
public:
    using UDFs = std::vector<PlanningBorrow<const PythonUDF>>;
    UDFs udfs() const {
        auto access = CurrentAccess::get();
        return FieldRead<std::vector<cppgc::Member<const PythonUDF>>>::read(access, fields_.get<0>());
    }
    Attributes result_attrs() const {
        auto access = CurrentAccess::get();
        return FieldRead<std::vector<cppgc::Member<const Attribute>>>::read(access, fields_.get<1>());
    }
    virtual int32_t eval_type() const = 0;
    Attributes output() const override {
        auto result = child()->output(); const auto produced = result_attrs();
        result.insert(result.end(), produced.begin(), produced.end()); return result;
    }
    AttributeSet produced_attributes() const override {
        const auto produced = result_attrs(); return AttributeSet::from_expressions({produced.begin(), produced.end()});
    }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    using Fields = PlanningFields<std::vector<cppgc::Member<const PythonUDF>>, std::vector<cppgc::Member<const Attribute>>>;
    struct EvalArgs { PreparedOrigin origin; UnaryLike<LogicalPlan>::PreparedChildren children; Fields fields; };
    static EvalArgs prepare_eval(PlanningOwnerAccess &, UDFs, Attributes, Ptr);
    BaseEvalPython(PlanningOwnerAccess &access, EvalArgs &&args) noexcept
        : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override { return rebuild(udfs(), result_attrs(), children.at(0)); }
    virtual Ptr rebuild(UDFs, Attributes, Ptr) const = 0;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::EVAL_PYTHON_UDF}; }
private:
    const Fields fields_;
};
class BatchEvalPython final : public BaseEvalPython {
    struct GCArgs { EvalArgs base; };
    friend struct NodeFactory<BatchEvalPython>;
    static GCArgs prepare(PlanningOwnerAccess &access, UDFs udfs, Attributes attributes, Ptr child) {
        return {prepare_eval(access, std::move(udfs), std::move(attributes), child)};
    }
public:
    BatchEvalPython(PlanningOwnerAccess &access, GCArgs &&args) noexcept : BaseEvalPython(access, std::move(args.base)) {}
    int32_t eval_type() const override { return 100; }
    std::string node_name() const override { return "BatchEvalPython"; }
protected:
    Ptr rebuild(UDFs udfs, Attributes attributes, Ptr child) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<BatchEvalPython>::make(access, std::move(udfs), std::move(attributes), child);
    }
};
class ArrowEvalPython final : public BaseEvalPython {
    struct GCArgs { EvalArgs base; int32_t eval_type; };
    friend struct NodeFactory<ArrowEvalPython>;
    static GCArgs prepare(PlanningOwnerAccess &access, UDFs udfs, Attributes attributes, Ptr child, int32_t eval_type) {
        return {prepare_eval(access, std::move(udfs), std::move(attributes), child), eval_type};
    }
public:
    ArrowEvalPython(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BaseEvalPython(access, std::move(args.base)), eval_type_(args.eval_type) {}
    int32_t eval_type() const override { return eval_type_; }
    std::string node_name() const override { return "ArrowEvalPython"; }
protected:
    Ptr rebuild(UDFs udfs, Attributes attributes, Ptr child) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<ArrowEvalPython>::make(access, std::move(udfs), std::move(attributes), child, eval_type());
    }
private:
    const int32_t eval_type_;
};
// Reuse the existing UDTF generator boundary recognized by PlanHelper.
class BaseEvalPythonUDTF : public BaseEvalUDTF {
public:
    PlanningBorrow<const PythonUDTF> python_udtf() const { return CurrentAccess::get().local(fields_.get<0>()); }
    PlanningBorrow<const Generator> udtf() const override { return python_udtf(); }
    Attributes required_child_output() const override {
        auto access = CurrentAccess::get();
        return FieldRead<std::vector<cppgc::Member<const Attribute>>>::read(access, fields_.get<1>());
    }
    Attributes result_attrs() const override {
        auto access = CurrentAccess::get();
        return FieldRead<std::vector<cppgc::Member<const Attribute>>>::read(access, fields_.get<2>());
    }
    virtual int32_t eval_type() const = 0;
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { BaseEvalUDTF::Trace(visitor); fields_.Trace(visitor); }
protected:
    using Fields = PlanningFields<cppgc::Member<const PythonUDTF>,
        std::vector<cppgc::Member<const Attribute>>, std::vector<cppgc::Member<const Attribute>>>;
    struct EvalArgs { PreparedOrigin origin; UnaryLike<LogicalPlan>::PreparedChildren children; Fields fields; };
    static EvalArgs prepare_eval(PlanningOwnerAccess &, PlanningBorrow<const PythonUDTF>, Attributes, Attributes, Ptr);
    BaseEvalPythonUDTF(PlanningOwnerAccess &access, EvalArgs &&args) noexcept
        : BaseEvalUDTF(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override {
        return rebuild(python_udtf(), required_child_output(), result_attrs(), children.at(0));
    }
    virtual Ptr rebuild(PlanningBorrow<const PythonUDTF>, Attributes, Attributes, Ptr) const = 0;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    const Fields fields_;
};
class BatchEvalPythonUDTF final : public BaseEvalPythonUDTF {
    struct GCArgs { EvalArgs base; };
    friend struct NodeFactory<BatchEvalPythonUDTF>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const PythonUDTF> function,
            Attributes required, Attributes results, Ptr child) {
        return {prepare_eval(access, function, std::move(required), std::move(results), child)};
    }
public:
    BatchEvalPythonUDTF(PlanningOwnerAccess &access, GCArgs &&args) noexcept : BaseEvalPythonUDTF(access, std::move(args.base)) {}
    int32_t eval_type() const override { return 300; }
    std::string node_name() const override { return "BatchEvalPythonUDTF"; }
protected:
    Ptr rebuild(PlanningBorrow<const PythonUDTF> function, Attributes required, Attributes results, Ptr child) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<BatchEvalPythonUDTF>::make(access, function, std::move(required), std::move(results), child);
    }
};
class ArrowEvalPythonUDTF final : public BaseEvalPythonUDTF {
    struct GCArgs { EvalArgs base; int32_t eval_type; };
    friend struct NodeFactory<ArrowEvalPythonUDTF>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const PythonUDTF> function,
            Attributes required, Attributes results, Ptr child, int32_t eval_type) {
        return {prepare_eval(access, function, std::move(required), std::move(results), child), eval_type};
    }
public:
    ArrowEvalPythonUDTF(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BaseEvalPythonUDTF(access, std::move(args.base)), eval_type_(args.eval_type) {}
    int32_t eval_type() const override { return eval_type_; }
    std::string node_name() const override { return "ArrowEvalPythonUDTF"; }
protected:
    Ptr rebuild(PlanningBorrow<const PythonUDTF> function, Attributes required, Attributes results, Ptr child) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<ArrowEvalPythonUDTF>::make(access, function, std::move(required), std::move(results), child, eval_type());
    }
private:
    const int32_t eval_type_;
};
} // namespace lemo::catalyst
