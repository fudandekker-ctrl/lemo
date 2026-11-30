#pragma once
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/catalyst/expressions/window_functions.hpp"

namespace lemo::catalyst {
// PG 17.4 windowfuncs.c metadata, consumed by standard Window. Unlike
// Spark's foldable-control NthValue/LeadLag/NTile, PG retains row-dependent
// controls and evaluates a navigation default only outside the partition.
// Only the non-frozen PG control domain uses this descriptor. The adapter
// uses standard NthValue/Lead/Lag/NTile when literal control facts suffice.
// Arguments stay inside the call; this descriptor contains no evaluator.
class BoundValueWindow final : public AggregateFunction, public AggregateWindowFunction {
    using Fields=PlanningFields<std::string,std::vector<cppgc::Member<const Expression>>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<BoundValueWindow>;
    static Prepared prepare(PlanningOwnerAccess &access,std::string name,Children arguments) {
        const bool navigation=name=="lead" || name=="lag";
        const size_t expected=name=="nth_value"?2:1;
        if ((!navigation && name!="nth_value" && name!="ntile") ||
            (navigation?(arguments.empty() || arguments.size()>3):arguments.size()!=expected))
            throw std::invalid_argument("PG value Window name/arity");
        std::vector<cppgc::Member<const Expression>> stored;
        for(const auto &argument:arguments) {
            if(!argument)throw std::invalid_argument("PG value Window null argument");
            stored.push_back(access.member(argument));
        }
        return {{capture_origin(),Fields(std::make_tuple(std::move(name),std::move(stored)))}};
    }
public:
    BoundValueWindow(PlanningOwnerAccess &access,GCArgs &&args) noexcept
        : AggregateFunction(access,std::move(args.origin)),fields_(std::move(args.fields)) {}
    const std::string &function_name() const { return fields_.get<0>(); }
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<1>()); }
    bool value_ignores_frame() const { return function_name()=="lead" || function_name()=="lag" || function_name()=="ntile"; }
    duckdb::LogicalType data_type() const override {
        return function_name()=="ntile"?duckdb::LogicalType::INTEGER:children()[0]->data_type();
    }
    TypeAnnotationsPtr type_annotations() const override {
        return function_name()=="ntile"?TypeAnnotationsPtr{}:children()[0]->type_annotations();
    }
    bool nullable() const override { return true; }
    bool deterministic() const override { return false; }
    bool throwable() const override { return true; }
    TypeCheckResult check_input_data_types() const override {
        const auto mismatch=[](const std::string &message) {
            return TypeCheckResult{TypeCheckResult::Kind::DataTypeMismatch,message,{}};
        };
        if(function_name()=="ntile" && children()[0]->data_type()!=duckdb::LogicalType::INTEGER)
            return mismatch("PG ntile requires INTEGER buckets");
        if((function_name()=="nth_value" || function_name()=="lead" || function_name()=="lag") &&
            children().size()>1 && children()[1]->data_type()!=duckdb::LogicalType::INTEGER)
            return mismatch("PG value Window requires INTEGER control");
        if(children().size()==3 && !children()[2]->data_type().EqualsIncludingCollation(data_type()))
            return mismatch("PG navigation default type differs from its value");
        // NULL, nonpositive nth/buckets and dynamic controls are runtime
        // facts, not reasons to discard an already-bound query's LP.
        return {};
    }
    PlanningBorrow<const WindowFrame> frame() const override {
        auto access=CurrentAccess::get();return NodeFactory<UnspecifiedFrame>::make(access);
    }
    duckdb::LogicalType agg_buffer_schema() const override { throw std::logic_error("PG value Window state belongs to DuckDB"); }
    BufferAttributes agg_buffer_attributes() const override { throw std::logic_error("PG value Window state belongs to DuckDB"); }
    BufferAttributes input_agg_buffer_attributes() const override { throw std::logic_error("PG value Window state belongs to DuckDB"); }
    void Trace(cppgc::Visitor *visitor) const override {
        AggregateFunction::Trace(visitor);AggregateWindowFunction::Trace(visitor);fields_.Trace(visitor);
    }
    std::string node_name() const override { return "BoundValueWindow"; }
    std::string pretty_name() const override { return function_name(); }
    std::string arg_string(int32_t) const override { return function_name(); }
    std::string code_arguments() const override { return quote_json(function_name()); }
    JsonFields json_fields() const override {
        return {{"function",quote_json(function_name())},{"semanticSource",quote_json("postgresql-17.4")},
            {"respectNulls","true"},{"valueIgnoresFrame",value_ignores_frame()?"true":"false"},
            {"controlEvaluation",quote_json(function_name()=="ntile"?"until_partition_initialized":"current_row")},
            {"nullControlReturnsNull","true"},{"navigationDefault",quote_json(function_name()=="lead" || function_name()=="lag"?"only_if_target_outside_partition":"not_applicable")},
            {"valueEvaluation",quote_json(function_name()=="ntile"?"not_applicable":function_name()=="nth_value"?"target_frame_row":"target_partition_row")}};
    }
protected:
    Ptr copy_with_children(Children children) const override {
        auto access=CurrentAccess::get();return NodeFactory<BoundValueWindow>::make(access,function_name(),std::move(children));
    }
    bool same_parameters(const Expression &other) const override {
        return function_name()==static_cast<const BoundValueWindow &>(other).function_name();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(function_name()); }
private:
    const Fields fields_;
};
}
