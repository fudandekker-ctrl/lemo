#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/planning_native_snapshot.hpp"
#include "lemo/native_planning/catalyst_aggregate_window.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/window_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/function/window/ranking_functions.hpp>
#include <duckdb/function/window/rows_functions.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <tuple>
namespace lemo {
namespace c = catalyst;
namespace d = duckdb;
namespace {
const char *name(c::RankingWindowKind kind) {
    switch (kind) {
    case c::RankingWindowKind::RowNumber: return "row_number";
    case c::RankingWindowKind::Rank: return "rank";
    case c::RankingWindowKind::DenseRank: return "dense_rank";
    case c::RankingWindowKind::PercentRank: return "percent_rank";
    case c::RankingWindowKind::CumeDist: return "cume_dist";
    case c::RankingWindowKind::NTile: return "ntile";
    }
    throw std::invalid_argument("invalid native ranking function kind");
}
d::WindowFunction builtin(c::RankingWindowKind kind) {
    switch (kind) {
    case c::RankingWindowKind::RowNumber: return d::RowNumberFun::GetFunction();
    case c::RankingWindowKind::Rank: return d::RankFun::GetFunction();
    case c::RankingWindowKind::DenseRank: return d::DenseRankFun::GetFunction();
    case c::RankingWindowKind::PercentRank: return d::PercentRankFun::GetFunction();
    case c::RankingWindowKind::CumeDist: return d::CumeDistFun::GetFunction();
    case c::RankingWindowKind::NTile: return d::NtileFun::GetFunction();
    }
    throw std::invalid_argument("invalid native ranking function kind");
}
auto callbacks(const d::WindowFunctionCallbacks &f) {
    return std::tie(f.bind,f.bounds,f.sharing,f.global,f.local,f.sink,f.finalize,f.evaluate,
        f.can_stream,f.streaming_state,f.stream,f.serialize,f.deserialize);
}
auto properties(const d::WindowFunctionProperties &p) {
    return std::tie(p.stability,p.null_handling,p.errors,p.collation_handling,
        p.can_distinct,p.can_filter,p.can_order_by,p.can_exclude,p.can_ignore_nulls);
}
void validate(const d::BoundWindowExpression &window, c::RankingWindowKind kind) {
    const auto expected = builtin(kind);
    const auto &function = window.WindowFunction();
    if (!function || window.AggregateFunction() || window.BindInfo() || window.GetChildren().size()!=(kind==c::RankingWindowKind::NTile?size_t(1):size_t(0)) ||
        function->window_enum != expected.window_enum ||
        callbacks(function->GetCallbacks()) != callbacks(expected.GetCallbacks()) ||
        properties(function->GetProperties()) != properties(expected.GetProperties()) ||
        !window.GetReturnType().EqualsIncludingCollation(expected.GetReturnType()))
        throw std::invalid_argument("native ranking function is not the fixed builtin definition");
    if(kind==c::RankingWindowKind::NTile && window.GetChildren()[0]->GetReturnType()!=d::LogicalType::BIGINT)
        throw std::invalid_argument("native NTile requires its builtin BIGINT bucket argument");
}
d::unique_ptr<d::BoundWindowExpression> bind_template(d::Connection &connection, c::RankingWindowKind kind, int32_t buckets=0, bool runtime=false) {
    d::unique_ptr<d::BoundWindowExpression> result;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry = d::Catalog::GetEntry<d::WindowFunctionCatalogEntry>(*connection.context,
            d::QualifiedName(d::Identifier("system"),d::Identifier("main"),d::Identifier(name(kind))));
        d::FunctionBinder binder(*connection.context);
        d::ErrorData error;
        d::vector<d::LogicalType> orders, argument_orders;
        d::vector<std::pair<d::Identifier,d::unique_ptr<d::Expression>>> arguments;
        if(kind==c::RankingWindowKind::NTile) {
            if (runtime) {
                arguments.emplace_back(d::Identifier(), d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::INTEGER, 0));
            } else {
                if(buckets<=0)throw std::invalid_argument("native NTile requires a positive source INTEGER bucket count");
                arguments.emplace_back(d::Identifier(),d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(buckets)));
            }
        } else if(buckets)throw std::invalid_argument("non-NTile ranking cannot carry buckets");
        result = binder.BindWindowFunction(entry,std::move(arguments),error,orders,argument_orders);
        if (!result) error.Throw();
        if (!result) throw std::logic_error("native ranking binding returned no expression");
        validate(*result,kind);
        result->WindowStartMutable() = d::WindowBoundary::UNBOUNDED_PRECEDING;
        result->WindowEndMutable() = kind==c::RankingWindowKind::CumeDist?
            d::WindowBoundary::CURRENT_ROW_RANGE:d::WindowBoundary::CURRENT_ROW_ROWS;
    });
    return result;
}
bool same_snapshot(const NativeExpressionSnapshot &a, const NativeExpressionSnapshot &b) {
    return a.version==b.version && a.build==b.build && a.dialect_compatibility_mode==b.dialect_compatibility_mode &&
        a.payload==b.payload && a.properties.type.EqualsIncludingCollation(b.properties.type) &&
        a.properties.foldable==b.properties.foldable && a.properties.consistent==b.properties.consistent &&
        a.properties.volatile_expression==b.properties.volatile_expression && a.properties.can_throw==b.properties.can_throw;
}
class Definition final : public c::NativeRankingWindowDefinition {
    using Fields = c::PlanningFields<c::RankingWindowKind, c::QualifiedNative<NativeExpressionSnapshot>, int32_t>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<Definition>;
    static GCArgs prepare(c::PlanningOwnerAccess &, c::RankingWindowKind kind, NativeExpressionSnapshot snapshot, int32_t buckets=0) {
        auto value_0 = kind;
        auto value_1 = c::qualify_native(std::move(snapshot));
        return {Fields(std::make_tuple(std::move(value_0), std::move(value_1),buckets))};
    }
public:
    Definition(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::NativeRankingWindowDefinition(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { c::NativeRankingWindowDefinition::Trace(v); fields_.Trace(v); }
    c::RankingWindowKind kind() const override { return stored_kind(); }
    std::optional<int32_t> bucket_count() const override {
        return stored_kind()==c::RankingWindowKind::NTile && !uses_runtime_buckets() ?
            std::optional<int32_t>(fields_.get<2>()) : std::nullopt;
    }
    bool uses_runtime_buckets() const override {
        return stored_kind()==c::RankingWindowKind::NTile && fields_.get<2>()==0;
    }
    const d::LogicalType &result_type() const override { return stored_snapshot().properties.type; }
    bool deterministic() const override { return stored_snapshot().properties.consistent && !stored_snapshot().properties.volatile_expression; }
    // Native Expression::CanThrow does not certify window callbacks/state.
    bool throwable() const override { return true; }
    bool equals(const c::NativeRankingWindowDefinition &other) const override {
        const auto *definition = dynamic_cast<const Definition *>(&other);
        return definition && stored_kind()==definition->stored_kind() && fields_.get<2>()==definition->fields_.get<2>() && same_snapshot(stored_snapshot(),definition->stored_snapshot());
    }
    size_t hash_code() const override { return std::hash<std::string>{}(stored_snapshot().payload)^static_cast<size_t>(stored_kind()); }
    d::unique_ptr<d::BoundWindowExpression> restore(d::Connection &connection) const {
        auto current = bind_template(connection,stored_kind(),fields_.get<2>(),uses_runtime_buckets());
        if (!same_snapshot(stored_snapshot(),snapshot_native_expression(connection,*current)))
            throw std::invalid_argument("native ranking binding environment changed; rebind the function");
        auto restored = restore_native_expression(connection,stored_snapshot());
        auto *window = dynamic_cast<d::BoundWindowExpression *>(restored.get());
        if (!window) throw std::invalid_argument("native ranking definition restored another expression family");
        validate(*window,stored_kind());
        restored.release();
        return d::unique_ptr<d::BoundWindowExpression>(window);
    }
private:
    const Fields fields_;
    const c::RankingWindowKind &stored_kind() const { return fields_.get<0>(); }
    const NativeExpressionSnapshot &stored_snapshot() const { return fields_.get<1>().get(); }

};
}
execution::PlanningBorrow<const c::RankingWindowFunction> bind_native_ranking_window(d::Connection &connection,
    const execution::PlanningBorrow<const c::RankingWindowFunction> &function, bool allow_runtime_buckets) {
    auto access = execution::CurrentAccess::get();
    if (!function || !function->children_resolved()) throw std::invalid_argument("native ranking requires resolved internal order children");
    c::Expression::Ptr bucket;
    int32_t buckets=0;
    bool runtime=false;
    if(function->kind()==c::RankingWindowKind::NTile) {
        const auto tile=access.cast<const c::NTile>(function);
        if(!tile)throw std::invalid_argument("native NTile requires its concrete source descriptor");
        bucket=tile->buckets();
        runtime=allow_runtime_buckets || (tile->definition() && tile->definition()->uses_runtime_buckets());
        if (runtime) {
            if (bucket->data_type()!=d::LogicalType::INTEGER)
                throw std::invalid_argument("native runtime NTile requires an INTEGER bucket argument");
        } else {
            const auto check=tile->check_input_data_types();
            if(!check.is_success())throw std::invalid_argument("native NTile: "+check.message);
            auto count=c::IntegerLiteral::unapply(*bucket);
            if(!count) {
                auto value=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(bucket);
                if(value.type()!=d::LogicalType::INTEGER || value.IsNull() || value.GetValue<int32_t>()<=0)
                    throw std::invalid_argument("native NTile buckets must evaluate to a non-NULL positive INTEGER");
                count=value.GetValue<int32_t>();
                const auto original=bucket;
                bucket=c::CurrentOrigin::with_origin(original->origin(),[&] {
                    return c::NodeFactory<c::Literal>::make(access,std::move(value),original->type_annotations());
                });
                bucket->copy_tags_from(*original);
            }
            buckets=*count;
        }
    }
    auto native = bind_template(connection,function->kind(),buckets,runtime);
    auto definition = c::NodeFactory<Definition>::make(access, function->kind(),snapshot_native_expression(connection,*native),buckets);
    auto result = c::CurrentOrigin::with_origin(function->origin(),[&]() -> execution::PlanningBorrow<const c::RankingWindowFunction> {
        if (dynamic_cast<const c::RowNumber *>(function.operator->())) return c::NodeFactory<c::RowNumber>::make(access, definition);
        if (dynamic_cast<const c::Rank *>(function.operator->())) return c::NodeFactory<c::Rank>::make(access, c::Expression::Children(function->children().begin(), function->children().end()),definition);
        if (dynamic_cast<const c::DenseRank *>(function.operator->())) return c::NodeFactory<c::DenseRank>::make(access, c::Expression::Children(function->children().begin(), function->children().end()),definition);
        if (const auto percent=dynamic_cast<const c::PercentRank *>(function.operator->()))
            return c::NodeFactory<c::PercentRank>::make(access, c::Expression::Children(function->children().begin(), function->children().end()),definition,percent->n());
        if (const auto cume=dynamic_cast<const c::CumeDist *>(function.operator->()))
            return c::NodeFactory<c::CumeDist>::make(access,definition,cume->n());
        if (const auto tile=dynamic_cast<const c::NTile *>(function.operator->()))
            return c::NodeFactory<c::NTile>::make(access,bucket,definition,tile->n());
        throw std::invalid_argument("unsupported concrete ranking function");
    });
    result->copy_tags_from(*function);
    return result;
}
d::unique_ptr<d::BoundWindowExpression> compile_native_ranking_window_expression(d::Connection &connection,
    const c::WindowExpression &expression, const c::AttributeSeq &input) {
    auto access = execution::CurrentAccess::get();
    const auto function = access.cast<const c::RankingWindowFunction>(expression.window_function());
    if (!function || !function->binding_matches_input()) throw std::invalid_argument("ranking window requires a native-bound function");
    const auto *definition = dynamic_cast<const Definition *>(function->definition().operator->());
    if (!definition) throw std::invalid_argument("ranking window requires the native definition provider");
    const auto spec = expression.window_spec();
    const auto *frame = dynamic_cast<const c::SpecifiedWindowFrame *>(spec->frame_specification().operator->());
    if (!spec->resolved() || spec->order_spec().empty() || !frame || !function->accepts_frame(*frame))
        throw std::invalid_argument("ranking window requires analyzed ORDER and its actual required prefix frame");
    if (dynamic_cast<const c::RankLike *>(function.operator->())) {
        if (function->children().size()!=spec->order_spec().size()) throw std::invalid_argument("ranking internal ORDER scope mismatch");
        for (size_t i=0;i<function->children().size();++i)
            if (!function->children()[i]->fast_equals(*spec->order_spec()[i]->child()))
                throw std::invalid_argument("ranking internal ORDER scope mismatch");
    }
    auto result = definition->restore(connection);
    CatalystExpressionCompiler compiler(connection,input);
    if (definition->uses_runtime_buckets()) {
        auto buckets=compiler.compile(function->children()[0]);
        connection.context->RunFunctionInTransaction([&] {
            result->GetChildrenMutable()[0]=d::BoundCastExpression::AddCastToType(
                *connection.context,std::move(buckets),d::LogicalType::BIGINT);
        });
    }
    for (const auto &partition : spec->partition_spec()) {
        // Fixed SelectBinder prepares partition collation just as it prepares
        // ORDER keys. Window retains the original child column as output, so
        // no aggregate representative rewrite is needed here.
        auto key = prepare_native_grouping_key(connection,compiler.compile(partition));
        result->PartitionsMutable().push_back(std::move(key.key));
    }
    for (const auto &order : spec->order_spec()) result->OrderByMutable().push_back(compiler.compile_order(*order));
    if (function->kind() == c::RankingWindowKind::Rank && frame->native_rows_allow_empty())
        apply_native_basic_window_frame(connection, *result, *frame);
    return result;
}
} // namespace lemo
