#include "lemo/spark_task/expand.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb/planner/operator/logical_unnest.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_unnest_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <string_view>
namespace lemo {
namespace {namespace d=duckdb;namespace c=catalyst;
void require(bool condition,const char *message){if(!condition)throw std::invalid_argument(message);}
void check_expand_input(const execution::ExpandExec &expand, d::LogicalOperator &input) {
    input.ResolveOperatorTypes();
    const auto attributes = expand.child()->output();
    require(input.types.size() == attributes.size(), "Native Expand input width differs from planned child");
    for (size_t i = 0; i < attributes.size(); ++i)
        require(input.types[i].EqualsIncludingCollation(attributes[i]->data_type()),
            "Native Expand input type differs from planned child");
}
}
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_expand(d::Connection &connection,const execution::ExpandExec &expand,
    d::unique_ptr<d::LogicalOperator> input,d::TableIndex unnest_index,d::TableIndex projection_index){
    require(bool(input),"Native Expand requires its planned input");
    require(!expand.projections().empty(),"Native Expand requires at least one projection");
    require(unnest_index!=projection_index,"Native Expand table indexes must be distinct");
    check_expand_input(expand, *input);const auto attributes=expand.child()->output(),output=expand.output();
    const auto bindings=input->GetColumnBindings();CatalystExpressionCompiler compiler(connection,c::AttributeSeq(attributes));
    d::unique_ptr<d::Expression> list;
    d::LogicalType row_type=d::LogicalType::INTEGER;
    if(output.empty()){
        // The native list/UNNEST generates rows; its private value is discarded
        // by the zero-column projection, preserving the source row bag.
        d::vector<d::Value> markers(expand.projections().size(),d::Value::INTEGER(0));
        list=d::make_uniq<d::BoundConstantExpression>(d::Value::LIST(d::LogicalType::INTEGER,std::move(markers)));
    }else{
        d::vector<d::unique_ptr<d::Expression>> rows;std::vector<std::string> names;
        // Private STRUCT names repeat in the bound type of every row.
        // Extraction is ordinal, so short unique names preserve the layout.
        constexpr std::string_view short_names = "abcdefghijklmnopqrstuvwxyz";
        for (size_t i = 0; i < output.size(); ++i)
            names.push_back(i < short_names.size() ? std::string(1, short_names[i]) : "v" + std::to_string(i));
        for(const auto &projection:expand.projections()){
            d::vector<d::unique_ptr<d::Expression>> fields;
            for(size_t i=0;i<projection.size();++i){
                require(projection[i] && projection[i]->resolved() && projection[i]->data_type().EqualsIncludingCollation(output[i]->data_type()) &&
                    c::same_type_annotations(projection[i]->type_annotations(),output[i]->type_annotations()),"Native Expand projection type differs from declared output");
                auto field = compiler.compile(projection[i]);
                // UNNEST evaluates the list for a whole input batch before it
                // yields a row. Only these artificially grouped projections
                // need the no-throw proof; ordinary Task evaluation is native.
                require(!field->CanThrow() && !field->IsVolatile() && field->IsConsistent(),
                    "Native Expand requires deterministic nonthrowing native projection fields");
                fields.push_back(std::move(field));
            }
            rows.push_back(bind_native_struct(connection,names,std::move(fields)));
        }
        list=bind_native_scalar(connection,"main","list_value",std::move(rows));row_type=d::ListType::GetChildType(list->GetReturnType());
    }
    d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(list,[&](auto &reference,auto &node){
        require(reference.Index()<bindings.size(),"Native Expand input slot outside layout");
        node=d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(),bindings[reference.Index()]);
    });
    auto unnest=d::make_uniq<d::BoundUnnestExpression>(row_type);unnest->ChildMutable()=std::move(list);
    auto expanded=d::make_uniq<d::LogicalUnnest>(unnest_index);expanded->expressions.push_back(std::move(unnest));expanded->children.push_back(std::move(input));
    d::vector<d::unique_ptr<d::Expression>> projections;
    for(size_t i=0;i<output.size();++i){
        d::vector<d::unique_ptr<d::Expression>> fields;fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(row_type,d::ColumnBinding(unnest_index,d::ProjectionIndex(0))));
        fields.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(static_cast<int64_t>(i)+1)));
        auto value=bind_native_scalar(connection,"main","struct_extract_at",std::move(fields));
        require(value->GetReturnType().EqualsIncludingCollation(output[i]->data_type()),"Native Expand result type changed in native binding");projections.push_back(std::move(value));
    }
    auto result=d::make_uniq<d::LogicalProjection>(projection_index,std::move(projections));result->children.push_back(std::move(expanded));result->ResolveOperatorTypes();return result;
}
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_expand_row_witness(d::Connection &connection,
        const execution::ExpandExec &expand, d::unique_ptr<d::LogicalOperator> input,
        d::TableIndex unnest_index, d::TableIndex projection_index, d::TableIndex seal_index) {
    require(bool(input), "Native Expand row witness requires its planned input");
    require(expand.output().empty() && !expand.projections().empty(),
        "Native Expand row witness requires a nonempty zero-business projection domain");
    for (const auto &projection : expand.projections())
        require(projection.empty(), "Native Expand row witness cannot carry business projection fields");
    require(unnest_index != projection_index && unnest_index != seal_index && projection_index != seal_index,
        "Native Expand row witness table indexes must be distinct");
    check_expand_input(expand, *input);
    d::vector<d::unique_ptr<d::Expression>> rows;
    for (size_t i = 0; i < expand.projections().size(); ++i) {
        d::vector<d::unique_ptr<d::Expression>> fields;
        fields.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
        rows.push_back(bind_native_struct(connection, {"__native_expand_row_witness"}, std::move(fields)));
    }
    auto list = bind_native_scalar(connection, "main", "list_value", std::move(rows));
    const auto row_type = d::ListType::GetChildType(list->GetReturnType());
    auto unnest = d::make_uniq<d::BoundUnnestExpression>(row_type);
    unnest->ChildMutable() = std::move(list);
    auto generated = d::make_uniq<d::LogicalUnnest>(unnest_index);
    generated->expressions.push_back(std::move(unnest));
    generated->children.push_back(std::move(input));
    d::vector<d::unique_ptr<d::Expression>> args;
    args.push_back(d::make_uniq<d::BoundColumnRefExpression>(row_type,
        d::ColumnBinding(unnest_index, d::ProjectionIndex(0))));
    args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
    d::vector<d::unique_ptr<d::Expression>> extracted;
    extracted.push_back(bind_native_scalar(connection, "main", "struct_extract_at", std::move(args)));
    auto projection = d::make_uniq<d::LogicalProjection>(projection_index, std::move(extracted));
    projection->children.push_back(std::move(generated));
    projection->ResolveOperatorTypes();
    d::vector<d::unique_ptr<d::Expression>> sealed;
    sealed.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,
        projection->GetColumnBindings().at(0)));
    auto result = d::make_uniq<d::LogicalProjection>(seal_index, std::move(sealed));
    result->children.push_back(std::move(projection));
    result->ResolveOperatorTypes();
    return result;
}
} // namespace lemo
