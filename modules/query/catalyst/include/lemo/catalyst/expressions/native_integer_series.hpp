#pragma once
#include "lemo/catalyst/expressions/literal.hpp"

namespace lemo::catalyst {
// An internal provider of the existing Spark Generator contract. Only the
// three traced expression children enter the graph, never a native function,
// Connection, bind data, evaluator, iterator, callback or generated row.
class NativeIntegerSeriesGenerator final : public Generator {
    using Fields=PlanningFields<std::vector<cppgc::Member<const Expression>>,bool,bool,bool,bool>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct NodeFactory<NativeIntegerSeriesGenerator>;
    static GCArgs prepare(PlanningOwnerAccess &access,Children arguments,bool ordinality,bool fixed_from,bool project_set,bool lateral_ordinal) {
        if(arguments.size()!=3)throw std::invalid_argument("integer series Generator requires three BIGINT arguments");
        auto origin=capture_origin();std::vector<cppgc::Member<const Expression>> stored;
        for(const auto &argument:arguments) {
            if(!argument)throw std::invalid_argument("null integer series Generator argument");
            stored.push_back(access.member(argument));
        }
        return {std::move(origin),Fields(std::make_tuple(std::move(stored),ordinality,fixed_from,project_set,lateral_ordinal))};
    }
public:
    NativeIntegerSeriesGenerator(PlanningOwnerAccess &access,GCArgs &&args) noexcept
        : Generator(access,std::move(args.origin)),fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { Generator::Trace(visitor);fields_.Trace(visitor); }
    TypeCheckResult check_input_data_types() const override {
        for(const auto &argument:children())if(!argument->resolved() || argument->data_type()!=duckdb::LogicalType::BIGINT ||
                argument->type_annotations() || argument->data_type().HasAlias() || argument->data_type().HasExtensionInfo())
            return {TypeCheckResult::Kind::DataTypeMismatch,"integer series Generator requires resolved plain BIGINT arguments",{}};
        return {};
    }
    bool fixed_zero_step() const {
        if (!fields_.get<2>()) return false;
        for (const auto &argument : children()) {
            const auto literal = CurrentAccess::get().cast<const Literal>(argument);
            if (!literal || literal->value().IsNull() || literal->data_type() != duckdb::LogicalType::BIGINT) return false;
        }
        return CurrentAccess::get().cast<const Literal>(children()[2])->value().GetValue<int64_t>() == 0;
    }
    bool lateral_ordinal() const {return fields_.get<4>();}
    bool project_set() const {return fields_.get<3>();}
    bool ordinality() const {return fields_.get<1>();}
    duckdb::LogicalType element_schema() const override {
        if(ordinality())return duckdb::LogicalType::STRUCT({{"value",duckdb::LogicalType::BIGINT},{"ordinality",duckdb::LogicalType::BIGINT}});
        return duckdb::LogicalType::STRUCT({{"value",duckdb::LogicalType::BIGINT}});
    }
    TypeAnnotationsPtr element_schema_annotations() const override {
        if(ordinality())return TypeAnnotations::struct_type(element_schema(),{{"value",duckdb::LogicalType::BIGINT,false,{},{}},{"ordinality",duckdb::LogicalType::BIGINT,false,{},{}}});
        return TypeAnnotations::struct_type(element_schema(),{{"value",duckdb::LogicalType::BIGINT,false,{},{}}});
    }
    bool throwable() const override { return true; } // Zero step/row-domain errors remain demand-driven.
    std::string node_name() const override { return "NativeIntegerSeries"; }
    std::string arg_string(int32_t max_fields) const override {
        std::string result=ordinality()?"ordinality=true;":"";
        for(size_t i=0;i<children().size() && i< lemo::catalyst::diagnostic_field_count(max_fields);++i){if(i)result+=",";result+=children()[i]->simple_string(max_fields);}
        return result;
    }
    std::string code_arguments() const override { return arg_string(3); }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children arguments) const override {
        auto access=CurrentAccess::get();return NodeFactory<NativeIntegerSeriesGenerator>::make(access,std::move(arguments),ordinality(),fields_.get<2>(),project_set(),lateral_ordinal());
    }
    bool same_parameters(const Expression &other) const override { const auto &series=static_cast<const NativeIntegerSeriesGenerator &>(other); return ordinality()==series.ordinality() && fields_.get<2>()==series.fields_.get<2>() && project_set()==series.project_set() && lateral_ordinal()==series.lateral_ordinal(); }
    size_t parameter_hash() const override { return size_t(ordinality()) | (size_t(fields_.get<2>()) << 1) | (size_t(project_set()) << 2) | (size_t(lateral_ordinal()) << 3); }
private:
    const Fields fields_;
};
} // namespace lemo::catalyst
