#include "cspark/native_planning/catalyst_ranking_window.hpp"
#include "cspark/duckdb/expression_definition.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/window_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/function/window/ranking_functions.hpp>
#include <duckdb/function/window/rows_functions.hpp>
#include <duckdb/main/client_context.hpp>
#include <tuple>
namespace cspark {
namespace c = catalyst;
namespace d = duckdb;
namespace {
const char *name(c::RankingWindowKind kind) {
    switch (kind) {
    case c::RankingWindowKind::RowNumber: return "row_number";
    case c::RankingWindowKind::Rank: return "rank";
    case c::RankingWindowKind::DenseRank: return "dense_rank";
    }
    throw std::invalid_argument("invalid native ranking function kind");
}
d::WindowFunction builtin(c::RankingWindowKind kind) {
    switch (kind) {
    case c::RankingWindowKind::RowNumber: return d::RowNumberFun::GetFunction();
    case c::RankingWindowKind::Rank: return d::RankFun::GetFunction();
    case c::RankingWindowKind::DenseRank: return d::DenseRankFun::GetFunction();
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
    if (!function || window.AggregateFunction() || window.BindInfo() || !window.GetChildren().empty() ||
        function->window_enum != expected.window_enum ||
        callbacks(function->GetCallbacks()) != callbacks(expected.GetCallbacks()) ||
        properties(function->GetProperties()) != properties(expected.GetProperties()) ||
        !window.GetReturnType().EqualsIncludingCollation(expected.GetReturnType()))
        throw std::invalid_argument("native ranking function is not the fixed builtin definition");
}
d::unique_ptr<d::BoundWindowExpression> bind_template(d::Connection &connection, c::RankingWindowKind kind) {
    d::unique_ptr<d::BoundWindowExpression> result;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry = d::Catalog::GetEntry<d::WindowFunctionCatalogEntry>(*connection.context,
            d::QualifiedName(d::Identifier("system"),d::Identifier("main"),d::Identifier(name(kind))));
        d::FunctionBinder binder(*connection.context);
        d::ErrorData error;
        d::vector<d::LogicalType> orders, argument_orders;
        result = binder.BindWindowFunction(entry,{},error,orders,argument_orders);
        if (!result) error.Throw();
        if (!result) throw std::logic_error("native ranking binding returned no expression");
        validate(*result,kind);
        result->WindowStartMutable() = d::WindowBoundary::UNBOUNDED_PRECEDING;
        result->WindowEndMutable() = d::WindowBoundary::CURRENT_ROW_ROWS;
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
public:
    Definition(c::RankingWindowKind kind, NativeExpressionSnapshot snapshot) : kind_(kind),snapshot_(std::move(snapshot)) {}
    c::RankingWindowKind kind() const override { return kind_; }
    const d::LogicalType &result_type() const override { return snapshot_.properties.type; }
    bool deterministic() const override { return snapshot_.properties.consistent && !snapshot_.properties.volatile_expression; }
    // Native Expression::CanThrow does not certify window callbacks/state.
    bool throwable() const override { return true; }
    bool equals(const c::NativeRankingWindowDefinition &other) const override {
        const auto *definition = dynamic_cast<const Definition *>(&other);
        return definition && kind_==definition->kind_ && same_snapshot(snapshot_,definition->snapshot_);
    }
    size_t hash_code() const override { return std::hash<std::string>{}(snapshot_.payload)^static_cast<size_t>(kind_); }
    d::unique_ptr<d::BoundWindowExpression> restore(d::Connection &connection) const {
        auto current = bind_template(connection,kind_);
        if (!same_snapshot(snapshot_,snapshot_native_expression(connection,*current)))
            throw std::invalid_argument("native ranking binding environment changed; rebind the function");
        auto restored = restore_native_expression(connection,snapshot_);
        auto *window = dynamic_cast<d::BoundWindowExpression *>(restored.get());
        if (!window) throw std::invalid_argument("native ranking definition restored another expression family");
        validate(*window,kind_);
        restored.release();
        return d::unique_ptr<d::BoundWindowExpression>(window);
    }
private:
    const c::RankingWindowKind kind_;
    const NativeExpressionSnapshot snapshot_;
};
}
std::shared_ptr<const c::RankingWindowFunction> bind_native_ranking_window(d::Connection &connection,
    const std::shared_ptr<const c::RankingWindowFunction> &function) {
    if (!function || !function->children_resolved()) throw std::invalid_argument("native ranking requires resolved internal order children");
    auto native = bind_template(connection,function->kind());
    auto definition = std::make_shared<Definition>(function->kind(),snapshot_native_expression(connection,*native));
    auto result = c::CurrentOrigin::with_origin(function->origin(),[&]() -> std::shared_ptr<const c::RankingWindowFunction> {
        if (dynamic_cast<const c::RowNumber *>(function.get())) return std::make_shared<c::RowNumber>(definition);
        if (dynamic_cast<const c::Rank *>(function.get())) return std::make_shared<c::Rank>(function->children(),definition);
        if (dynamic_cast<const c::DenseRank *>(function.get())) return std::make_shared<c::DenseRank>(function->children(),definition);
        throw std::invalid_argument("unsupported concrete ranking function");
    });
    result->copy_tags_from(*function);
    return result;
}
d::unique_ptr<d::BoundWindowExpression> compile_native_ranking_window_expression(d::Connection &connection,
    const c::WindowExpression &expression, const c::AttributeSeq &input) {
    const auto function = std::dynamic_pointer_cast<const c::RankingWindowFunction>(expression.window_function());
    if (!function || !function->binding_matches_input()) throw std::invalid_argument("ranking window requires a native-bound function");
    const auto *definition = dynamic_cast<const Definition *>(function->definition().get());
    if (!definition) throw std::invalid_argument("ranking window requires the native definition provider");
    const auto spec = expression.window_spec();
    const auto *frame = dynamic_cast<const c::SpecifiedWindowFrame *>(spec->frame_specification().get());
    if (!spec->resolved() || spec->order_spec().empty() || !frame || !(frame->frame_type()==c::RowFrame) ||
        !dynamic_cast<const c::UnboundedPreceding *>(frame->lower().get()) ||
        !dynamic_cast<const c::CurrentRow *>(frame->upper().get()))
        throw std::invalid_argument("ranking window requires analyzed ORDER and ROWS UNBOUNDED PRECEDING/CURRENT ROW frame");
    if (dynamic_cast<const c::RankLike *>(function.get())) {
        if (function->children().size()!=spec->order_spec().size()) throw std::invalid_argument("ranking internal ORDER scope mismatch");
        for (size_t i=0;i<function->children().size();++i)
            if (!function->children()[i]->fast_equals(*spec->order_spec()[i]->child()))
                throw std::invalid_argument("ranking internal ORDER scope mismatch");
    }
    auto result = definition->restore(connection);
    CatalystExpressionCompiler compiler(connection,input);
    for (const auto &partition : spec->partition_spec()) {
        // Fixed SelectBinder prepares partition collation just as it prepares
        // ORDER keys. Window retains the original child column as output, so
        // no aggregate representative rewrite is needed here.
        auto key = prepare_native_grouping_key(connection,compiler.compile(partition));
        result->PartitionsMutable().push_back(std::move(key.key));
    }
    for (const auto &order : spec->order_spec()) result->OrderByMutable().push_back(compiler.compile_order(*order));
    return result;
}
} // namespace cspark
