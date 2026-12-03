// Test-only AST description provider for fixed Spark Project.matchSchema.
// No native binding, cast implementation, evaluator or execution qualification.
#pragma once
#include "lemo/catalyst/plans/logical/project_schema_expression_description.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/constraint_expressions.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/higher_order_functions.hpp"
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include "lemo/catalyst/expressions/map_sort.hpp"
#include "lemo/catalyst/expressions/cast.hpp"

namespace lemo::test {
class ProjectSchemaDescription final : public catalyst::ProjectSchemaExpressionDescription {
    using Fields = catalyst::PlanningFields<std::vector<std::string>, bool>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<ProjectSchemaDescription>;
    static GCArgs prepare(catalyst::PlanningOwnerAccess &, bool fail_cast = false) {
        return {Fields(std::make_tuple(std::vector<std::string>{}, fail_cast))};
    }
    template<class T, class... Args> auto make(Args &&...args) const {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<T>::make(access, std::forward<Args>(args)...);
    }
    void record(std::string call) const { fields_.get<0>().push_back(std::move(call)); }
public:
    ProjectSchemaDescription(catalyst::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : ProjectSchemaExpressionDescription(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { ProjectSchemaExpressionDescription::Trace(v); fields_.Trace(v); }
    const std::vector<std::string> &calls() const { return fields_.get<0>(); }
    void clear() const { fields_.get<0>().clear(); }
    catalyst::Expression::Ptr struct_field(catalyst::Expression::Ptr input, size_t ordinal, bool known) const override {
        record("field:" + std::to_string(ordinal) + (known ? ":known" : ":plain"));
        if (known) input = make<catalyst::KnownNotNull>(input);
        return make<catalyst::GetStructField>(input, static_cast<int32_t>(ordinal));
    }
    catalyst::Expression::Ptr create_struct(const std::vector<catalyst::NamedExpressionPtr> &fields) const override {
        record("struct");
        return catalyst::CreateStruct::apply(catalyst::Expression::Children(fields.begin(), fields.end()));
    }
    catalyst::Expression::Ptr if_null_else(catalyst::Expression::Ptr input, const catalyst::AnnotatedType &type,
                                          catalyst::Expression::Ptr otherwise) const override {
        record("guard");
        return make<catalyst::If>(make<catalyst::IsNull>(input), make<catalyst::Literal>(duckdb::Value(type.native_type), type.annotations), otherwise);
    }
    catalyst::Expression::Ptr lambda_variable(const std::string &name, const catalyst::AnnotatedType &type, bool nullable) const override {
        record("lambda:" + name + (nullable ? ":nullable" : ":nonnull"));
        return make<catalyst::NamedLambdaVariable>(name, type.native_type, nullable, catalyst::ExprId::new_expr_id(),
            std::optional<catalyst::NamedLambdaVariable::Identity>{}, type.annotations);
    }
    catalyst::Expression::Ptr array_transform(catalyst::Expression::Ptr input, catalyst::Expression::Ptr parameter,
                                             catalyst::Expression::Ptr body) const override {
        record("transform");
        auto access = catalyst::CurrentAccess::get();
        const auto named = access.cast<const catalyst::NamedExpression>(parameter);
        if (!named) throw std::invalid_argument("fixture lambda requires a named parameter");
        return make<catalyst::ArrayTransform>(input, make<catalyst::LambdaFunction>(body, catalyst::LambdaFunction::Arguments{named}));
    }
    catalyst::Expression::Ptr map_keys(catalyst::Expression::Ptr input) const override {
        record("keys"); return make<catalyst::MapKeys>(input);
    }
    catalyst::Expression::Ptr map_values(catalyst::Expression::Ptr input) const override {
        record("values"); return make<catalyst::MapValues>(input);
    }
    catalyst::Expression::Ptr map_from_arrays(catalyst::Expression::Ptr keys, catalyst::Expression::Ptr values) const override {
        record("map"); return make<catalyst::MapFromArrays>(keys, values);
    }
    bool can_ansi_store_assign(const catalyst::AnnotatedType &from, const catalyst::AnnotatedType &to) const override {
        record("policy");
        // A single source-permitted metadata scenario, not a production cast table.
        return from.native_type == duckdb::LogicalType::INTEGER && to.native_type == duckdb::LogicalType::BIGINT;
    }
    catalyst::Expression::Ptr cast_ansi(catalyst::Expression::Ptr input, const catalyst::AnnotatedType &target,
                                       const std::string &timezone) const override {
        record("cast:" + timezone);
        if (fields_.get<1>()) throw std::runtime_error("fixture cast failed");
        return make<catalyst::Cast>(input, target.native_type, catalyst::CastMode::Native,
            std::optional<catalyst::NativeCastBinding>{}, target.annotations);
    }
private:
    mutable Fields fields_;
};
} // namespace lemo::test
