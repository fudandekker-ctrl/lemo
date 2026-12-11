// Spark 4.0.1 GenerateExec/ExplodeBase, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Native adaptation uses the pinned DuckDB 2.0.0 streaming generate_series,
// length, list_extract, struct extraction and map_entries kernels; no row evaluator or new fragment capability.
#include "lemo/spark_task/generate.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/expressions/native_integer_series.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_case_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <unordered_set>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>

namespace lemo {
namespace {
namespace c = catalyst;
namespace d = duckdb;
void require(bool condition, const char *message) {
    if (!condition) throw std::invalid_argument(message);
}
}
void validate_native_collection_generate(const execution::GenerateExec &node) {
    auto access = c::CurrentAccess::get();
    const auto explode = access.cast<const c::ExplodeBase>(node.generator());
    const auto inline_generator = access.cast<const c::Inline>(node.generator());
    const auto stack = access.cast<const c::Stack>(node.generator());
    const auto series = access.cast<const c::NativeIntegerSeriesGenerator>(node.generator());
    require((series || stack || inline_generator || access.cast<const c::Explode>(node.generator()) ||
        access.cast<const c::PosExplode>(node.generator())) && node.generator()->resolved() &&
        node.generator()->deterministic(), "native Generate requires resolved deterministic Explode/PosExplode/Inline/Stack");
    if (series) {
        require(!node.outer() && ((series->project_set() && !series->ordinality()) ||
            (series->lateral_ordinal() && series->ordinality() && !node.required_child_output().empty()) ||
            (series->fixed_zero_step() && node.required_child_output().empty())),
            "native fixed series Generate requires non-NULL constant controls and zero step");
    } else if (stack) {
        require(stack->binding_matches_input() && stack->num_rows() > 0,
            "native Stack requires its actual positive foldable Int row-count binding");
    } else {
        const auto collection_input = inline_generator ? inline_generator->child() : explode->child();
        const auto type = collection_input->data_type().id();
        require(type == d::LogicalTypeId::LIST || type == d::LogicalTypeId::ARRAY || (!inline_generator && type == d::LogicalTypeId::MAP),
            "native Generate requires an array or Map; custom generators are not implemented");
    }
    const auto fields = node.generator()->element_schema_annotations()->fields();
    const auto generated = node.generator_output();
    require(generated.size() == fields.size(), "native Generate output width differs from its element schema");
    const auto input = node.child()->output();
    std::unordered_set<c::ExprId, c::ExprIdHash> identities;
    for (auto attribute : input) identities.insert(attribute->expr_id());
    for (size_t i = 0; i < fields.size(); ++i) {
        require(generated[i] && generated[i]->resolved() &&
            generated[i]->data_type().EqualsIncludingCollation(fields[i].data_type) &&
            c::same_type_annotations(generated[i]->type_annotations(), fields[i].type_annotations) &&
            (generated[i]->nullable() || (!node.outer() && !fields[i].nullable)),
            "native Generate output type/annotation/NULL contract differs from its generator");
        require(identities.insert(generated[i]->expr_id()).second,
            "native Generate generated identities overlap its input or each other");
    }
    const c::AttributeSeq slots(input);
    for (auto required : node.required_child_output()) {
        const auto slot = slots.index_of(required->expr_id());
        require(slot >= 0 && required->data_type().EqualsIncludingCollation(input[size_t(slot)]->data_type()) &&
            c::same_type_annotations(required->type_annotations(), input[size_t(slot)]->type_annotations()) &&
            (required->nullable() || !input[size_t(slot)]->nullable()),
            "native Generate required output has no actual compatible child slot");
    }
}

namespace {
d::unique_ptr<d::LogicalOperator> compile_integer_series(d::Connection &connection, const execution::GenerateExec &node,
        const c::NativeIntegerSeriesGenerator &series, d::unique_ptr<d::LogicalOperator> input,
        d::TableIndex parameter_index, d::TableIndex series_index, d::TableIndex output_index) {
    d::vector<d::unique_ptr<d::Expression>> controls;
    const c::AttributeSeq slots(node.child()->output());
    CatalystExpressionCompiler compiler(connection,slots);
    const auto input_bindings = input->GetColumnBindings();
    for (const auto &argument : series.children()) {
        auto control = compiler.compile(argument);
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(control, [&](auto &reference, auto &expression) {
            require(reference.Index() < input_bindings.size(), "integer series control exceeds child layout");
            expression = d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(),input_bindings[reference.Index()]);
        });
        controls.push_back(std::move(control));
    }
    const auto carried = node.required_child_output();
    for (const auto &attribute : carried) {
        const auto slot = size_t(slots.index_of(attribute->expr_id()));
        controls.push_back(d::make_uniq<d::BoundColumnRefExpression>(attribute->data_type(),input_bindings.at(slot)));
    }
    // The stream's ordinality belongs to the input seed. Carry a private
    // seed column through the in-out call and discard it at the output.
    if (series.ordinality() && carried.empty()) controls.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
    auto seed = d::make_uniq<d::LogicalProjection>(parameter_index,std::move(controls));
    seed->children.push_back(std::move(input));
    seed->ResolveOperatorTypes();
    d::unique_ptr<d::LogicalGet> get;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry = d::Catalog::GetEntry<d::TableFunctionCatalogEntry>(*connection.context,
            d::QualifiedName("system","main","generate_series"));
        auto function = entry.functions.GetFunctionByArguments(*connection.context,d::vector<d::LogicalType>(3,d::LogicalType::BIGINT));
        require(function->in_out_function && function->init_local && function->init_global,
            "native fixed series requires its streaming integer kernel");
        d::vector<d::LogicalType> types{d::LogicalType::BIGINT};
        d::vector<d::Identifier> names{d::Identifier("value")};
        if (series.ordinality()) {
            types.push_back(d::LogicalType::BIGINT);
            names.emplace_back("ordinality");
        }
        get = d::make_uniq<d::LogicalGet>(series_index,d::BoundTableFunction(function),nullptr,std::move(types),std::move(names));
    });
    get->AddColumnId(0);
    get->input_table_types = d::vector<d::LogicalType>(3,d::LogicalType::BIGINT);
    if (series.ordinality()) {
        get->AddColumnId(1);
        get->ordinality_idx = 1;
        if (carried.empty()) get->projected_input.push_back(3);
    }
    for (size_t i = 0; i < carried.size(); ++i) get->projected_input.push_back(3+i);
    get->children.push_back(std::move(seed));
    get->ResolveOperatorTypes();
    if (!series.ordinality() && carried.empty()) return get;
    const auto bindings = get->GetColumnBindings();
    d::vector<d::unique_ptr<d::Expression>> output;
    for (size_t i = 0; i < carried.size(); ++i)
        output.push_back(d::make_uniq<d::BoundColumnRefExpression>(carried[i]->data_type(),bindings[i+(series.ordinality()?2:1)]));
    output.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[0]));
    if (series.ordinality())
        output.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[1]));
    auto projection = d::make_uniq<d::LogicalProjection>(output_index,std::move(output));
    projection->children.push_back(std::move(get));
    projection->ResolveOperatorTypes();
    return projection;
}

d::unique_ptr<d::LogicalOperator> compile_native_stack(d::Connection &connection,
        const execution::GenerateExec &node, const c::Stack &stack,
        d::unique_ptr<d::LogicalOperator> input, d::TableIndex capture_index,
        d::TableIndex parameter_index, d::TableIndex series_index, d::TableIndex output_index) {
    const auto attributes = node.child()->output();
    CatalystExpressionCompiler compiler(connection, c::AttributeSeq(attributes));
    // The description only carries analysis facts. Recheck against the exact
    // current control expression, rather than trusting a forged/stale count.
    const auto count = compiler.evaluate_constant(stack.children()[0]);
    require(count.type() == d::LogicalType::INTEGER && !count.IsNull() &&
        count.GetValue<int32_t>() == stack.num_rows() && stack.num_rows() > 0,
        "native Stack row-count binding differs from its evaluated control expression");
    const auto fields = node.generator_output();
    const auto width = fields.size();
    require(width > 0 && width == size_t(stack.num_fields()), "native Stack output width differs from its row/column layout");
    const auto bindings = input->GetColumnBindings();
    const auto values = stack.children().size() - 1;
    const auto required = node.required_child_output();
    d::vector<d::unique_ptr<d::Expression>> captured;
    for (size_t i = 0; i < values; ++i) {
        auto expression = compiler.compile(stack.children()[i + 1]);
        require(!expression->IsVolatile() && expression->IsConsistent() &&
            expression->GetReturnType().EqualsIncludingCollation(fields[i % width]->data_type()),
            "native Stack value requires its deterministic exact column type");
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(expression, [&](auto &reference, auto &value) {
            require(reference.Index() < bindings.size(), "native Stack value reference exceeds child layout");
            value = d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(), bindings[reference.Index()]);
        });
        captured.push_back(std::move(expression));
    }
    // Capture in source argument order, before arranging columns. No value
    // expression is reevaluated once for every generated row or padding cell.
    const c::AttributeSeq slots(attributes);
    for (auto attribute : required) {
        const auto slot = size_t(slots.index_of(attribute->expr_id()));
        captured.push_back(d::make_uniq<d::BoundColumnRefExpression>(input->types[slot], bindings[slot]));
    }
    auto capture = d::make_uniq<d::LogicalProjection>(capture_index, std::move(captured));
    capture->children.push_back(std::move(input)); capture->ResolveOperatorTypes();
    const auto ref = [&](size_t column) -> d::unique_ptr<d::Expression> {
        return d::make_uniq<d::BoundColumnRefExpression>(capture->types[column], d::ColumnBinding(capture_index, d::ProjectionIndex(column)));
    };
    const auto number = [](int64_t value) -> d::unique_ptr<d::Expression> {
        return d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(value));
    };
    d::vector<d::unique_ptr<d::Expression>> parameters;
    parameters.push_back(number(0)); parameters.push_back(number(int64_t(stack.num_rows()) - 1)); parameters.push_back(number(1));
    for (size_t column = 0; column < width; ++column) {
        d::vector<d::unique_ptr<d::Expression>> arguments;
        for (size_t i = column; i < values; i += width) arguments.push_back(ref(i));
        auto list = bind_native_scalar(connection, "main", "list_value", std::move(arguments));
        require(list->GetReturnType().id() == d::LogicalTypeId::LIST &&
            d::ListType::GetChildType(list->GetReturnType()).EqualsIncludingCollation(fields[column]->data_type()),
            "native Stack column list changed its declared type");
        parameters.push_back(std::move(list));
    }
    for (size_t i = 0; i < required.size(); ++i) parameters.push_back(ref(values + i));
    auto seed = d::make_uniq<d::LogicalProjection>(parameter_index, std::move(parameters));
    seed->children.push_back(std::move(capture));
    d::unique_ptr<d::LogicalGet> get;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry = d::Catalog::GetEntry<d::TableFunctionCatalogEntry>(*connection.context,
            d::QualifiedName("system", "main", "generate_series"));
        auto function = entry.functions.GetFunctionByArguments(*connection.context, d::vector<d::LogicalType>(3, d::LogicalType::BIGINT));
        require(function->in_out_function && function->init_local && function->init_global,
            "native Stack requires the pinned streaming integer series");
        get = d::make_uniq<d::LogicalGet>(series_index, d::BoundTableFunction(function), nullptr,
            d::vector<d::LogicalType>{d::LogicalType::BIGINT}, d::vector<d::Identifier>{d::Identifier("__stack_row")});
    });
    get->AddColumnId(0);
    get->input_table_types = d::vector<d::LogicalType>(3, d::LogicalType::BIGINT);
    for (size_t i = 3; i < seed->expressions.size(); ++i) get->projected_input.push_back(i);
    get->children.push_back(std::move(seed)); get->ResolveOperatorTypes();
    const auto generated = get->GetColumnBindings();
    const auto generated_ref = [&](size_t column) -> d::unique_ptr<d::Expression> {
        return d::make_uniq<d::BoundColumnRefExpression>(get->types[column], generated[column]);
    };
    d::vector<d::unique_ptr<d::Expression>> output;
    for (size_t i = 0; i < required.size(); ++i) output.push_back(generated_ref(1 + width + i));
    for (size_t column = 0; column < width; ++column) {
        d::vector<d::unique_ptr<d::Expression>> add;
        add.push_back(generated_ref(0)); add.push_back(number(1));
        auto index = bind_native_scalar(connection, "main", "+", std::move(add));
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(generated_ref(1 + column)); arguments.push_back(std::move(index));
        // Past the actual values in a column, list_extract emits typed NULL.
        // The lists scale with argument count, never with requested row count.
        output.push_back(bind_native_scalar(connection, "main", "list_extract", std::move(arguments)));
    }
    auto result = d::make_uniq<d::LogicalProjection>(output_index, std::move(output));
    result->children.push_back(std::move(get)); result->ResolveOperatorTypes();
    return result;
}
}

d::unique_ptr<d::LogicalOperator> compile_native_collection_generate(d::Connection &connection,
        const execution::GenerateExec &node, d::unique_ptr<d::LogicalOperator> input,
        d::TableIndex capture_index, d::TableIndex parameter_index,
        d::TableIndex series_index, d::TableIndex output_index) {
    validate_native_collection_generate(node);
    require(bool(input), "native Generate requires its actual child subtree");
    require(capture_index != parameter_index && capture_index != series_index && capture_index != output_index &&
        parameter_index != series_index && parameter_index != output_index && series_index != output_index,
        "native Generate table indexes must be distinct");
    input->ResolveOperatorTypes();
    const auto attributes = node.child()->output();
    require(input->types.size() == attributes.size(), "native Generate input width differs");
    for (size_t i = 0; i < attributes.size(); ++i)
        require(input->types[i].EqualsIncludingCollation(attributes[i]->data_type()), "native Generate input native type differs");
    auto access = c::CurrentAccess::get();
    if (const auto series = access.cast<const c::NativeIntegerSeriesGenerator>(node.generator()))
        return compile_integer_series(connection,node,*series,std::move(input),parameter_index,series_index,output_index);
    if (const auto stack = access.cast<const c::Stack>(node.generator()))
        return compile_native_stack(connection, node, *stack, std::move(input), capture_index, parameter_index, series_index, output_index);
    const auto explode = access.cast<const c::ExplodeBase>(node.generator());
    const auto inline_generator = access.cast<const c::Inline>(node.generator());
    const auto collection_input = inline_generator ? inline_generator->child() : explode->child();
    CatalystExpressionCompiler compiler(connection, c::AttributeSeq(attributes));
    const bool is_map = collection_input->data_type().id() == d::LogicalTypeId::MAP;
    auto collection = compiler.compile(collection_input);
    require(!collection->IsVolatile() && collection->IsConsistent(), "native Generate collection expression must be deterministic");
    const auto bindings = input->GetColumnBindings();
    d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(collection, [&](auto &reference, auto &expression) {
        require(reference.Index() < bindings.size(), "native Generate collection reference exceeds child layout");
        expression = d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(), bindings[reference.Index()]);
    });
    if (collection->GetReturnType().id() == d::LogicalTypeId::ARRAY)
        collection = d::BoundCastExpression::AddDefaultCastToType(std::move(collection),
            d::LogicalType::LIST(d::ArrayType::GetChildType(collection_input->data_type())));
    if (is_map) {
        // Convert the captured Map to its native entry list. Keys and values
        // retain one shared index/ordering; never perform independent lookups.
        d::vector<d::unique_ptr<d::Expression>> args;
        args.push_back(std::move(collection));
        collection = bind_native_scalar(connection, "main", "map_entries", std::move(args));
    }
    const auto required = node.required_child_output();
    const c::AttributeSeq slots(attributes);
    d::vector<d::unique_ptr<d::Expression>> captured;
    captured.push_back(std::move(collection)); // exactly one collection evaluation per input row
    for (auto attribute : required) {
        const auto slot = size_t(slots.index_of(attribute->expr_id()));
        captured.push_back(d::make_uniq<d::BoundColumnRefExpression>(input->types[slot], bindings[slot]));
    }
    auto capture = d::make_uniq<d::LogicalProjection>(capture_index, std::move(captured));
    capture->children.push_back(std::move(input));
    capture->ResolveOperatorTypes();
    const auto ref = [&](size_t column) -> d::unique_ptr<d::Expression> {
        return d::make_uniq<d::BoundColumnRefExpression>(capture->types[column], d::ColumnBinding(capture_index, d::ProjectionIndex(column)));
    };
    const auto scalar = [&](const std::string &name, d::unique_ptr<d::Expression> left,
            d::unique_ptr<d::Expression> right = {}) {
        d::vector<d::unique_ptr<d::Expression>> args;
        args.push_back(std::move(left));
        if (right) args.push_back(std::move(right));
        return bind_native_scalar(connection, "main", name, std::move(args));
    };
    const auto positive = [](d::unique_ptr<d::Expression> value) {
        return d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_GREATERTHAN,
            std::move(value), d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(0)));
    };
    const auto number = [](int64_t value) -> d::unique_ptr<d::Expression> {
        return d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(value));
    };
    // Spark collections/position use Int. The checked native cast rejects oversized
    // collections instead of wrapping a position; NULL/empty normalize to zero.
    auto length = scalar("length", ref(0));
    auto checked = d::BoundCastExpression::AddDefaultCastToType(length->Copy(), d::LogicalType::INTEGER);
    checked = d::BoundCastExpression::AddDefaultCastToType(std::move(checked), d::LogicalType::BIGINT);
    auto count = d::make_uniq<d::BoundCaseExpression>(positive(std::move(length)), std::move(checked), number(0));
    auto end = d::make_uniq<d::BoundCaseExpression>(positive(count->Copy()),
        scalar("-", count->Copy(), number(1)), number(node.outer() ? 0 : -1));
    d::vector<d::unique_ptr<d::Expression>> parameters;
    parameters.push_back(number(0)); parameters.push_back(std::move(end)); parameters.push_back(number(1));
    parameters.push_back(ref(0));
    for (size_t i = 0; i < required.size(); ++i) parameters.push_back(ref(i + 1));
    parameters.push_back(std::move(count));
    auto seed = d::make_uniq<d::LogicalProjection>(parameter_index, std::move(parameters));
    seed->children.push_back(std::move(capture));
    d::unique_ptr<d::LogicalGet> get;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry = d::Catalog::GetEntry<d::TableFunctionCatalogEntry>(*connection.context,
            d::QualifiedName("system", "main", "generate_series"));
        auto function = entry.functions.GetFunctionByArguments(*connection.context, d::vector<d::LogicalType>(3, d::LogicalType::BIGINT));
        require(function->in_out_function && function->init_local && function->init_global,
            "native Generate requires the pinned streaming integer series");
        get = d::make_uniq<d::LogicalGet>(series_index, d::BoundTableFunction(function), nullptr,
            d::vector<d::LogicalType>{d::LogicalType::BIGINT}, d::vector<d::Identifier>{d::Identifier("__collection_position")});
    });
    get->AddColumnId(0);
    get->input_table_types = d::vector<d::LogicalType>(3, d::LogicalType::BIGINT);
    for (size_t i = 3; i < seed->expressions.size(); ++i) get->projected_input.push_back(i);
    get->children.push_back(std::move(seed)); get->ResolveOperatorTypes();
    const auto generated = get->GetColumnBindings();
    const auto generated_ref = [&](size_t column) -> d::unique_ptr<d::Expression> {
        return d::make_uniq<d::BoundColumnRefExpression>(get->types[column], generated[column]);
    };
    d::vector<d::unique_ptr<d::Expression>> output;
    for (size_t i = 0; i < required.size(); ++i) output.push_back(generated_ref(i + 2));
    if (explode && explode->position()) {
        auto position = d::BoundCastExpression::AddDefaultCastToType(generated_ref(0), d::LogicalType::INTEGER);
        if (node.outer()) position = d::make_uniq<d::BoundCaseExpression>(positive(generated_ref(required.size() + 2)),
            std::move(position), d::make_uniq<d::BoundConstantExpression>(d::Value(d::LogicalType::INTEGER)));
        output.push_back(std::move(position));
    }
    auto element = scalar("list_extract", generated_ref(1), scalar("+", generated_ref(0), number(1)));
    if (inline_generator) {
        // Source Inline binds fields by ordinal, independently of field/output
        // names. NULL struct elements and missing outer elements retain one
        // generated row and propagate NULL through native field extraction.
        const auto name = element->GetReturnType().id() == d::LogicalTypeId::TUPLE ? "struct_extract" : "struct_extract_at";
        const auto width = node.generator_output().size();
        for (size_t i = 0; i < width; ++i)
            output.push_back(scalar(name, element->Copy(), number(int64_t(i + 1))));
    } else if (is_map) {
        const auto field_name = [](const char *name) -> d::unique_ptr<d::Expression> {
            return d::make_uniq<d::BoundConstantExpression>(d::Value(name));
        };
        // A missing outer entry is a NULL struct, so both fields become NULL.
        output.push_back(scalar("struct_extract", element->Copy(), field_name("key")));
        output.push_back(scalar("struct_extract", std::move(element), field_name("value")));
    } else output.push_back(std::move(element));
    auto result = d::make_uniq<d::LogicalProjection>(output_index, std::move(output));
    result->children.push_back(std::move(get)); result->ResolveOperatorTypes();
    return result;
}
}
