#include "cspark/native_planning/catalyst_inline_table.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_conversion_failure.hpp"
#include "cspark/native_planning/catalyst_local_relation.hpp"
#include "cspark/catalyst/expressions/eval_helper.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include <duckdb/main/client_context.hpp>
#include "cspark/common/cancelled.hpp"
#include <algorithm>
#include "cspark/duckdb/semantic.hpp"
#include <duckdb/planner/expression_binder.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include "cspark/catalyst/expressions/cast.hpp"
namespace cspark {
namespace c = catalyst;
NativeInlineTableEvaluator::GCArgs NativeInlineTableEvaluator::prepare(c::PlanningOwnerAccess &, NativePlanningConnection owner) {
    if (!owner || !owner.get()->context) throw std::invalid_argument("inline table requires live native owner");
    return {Fields({c::qualify_native(std::move(owner))})};
}
bool NativeInlineTableEvaluator::evaluable(const c::Expression::Ptr &expression) const {
    CatalystExpressionCompiler compiler(*connection(),c::AttributeSeq({}));
    auto native=compiler.compile(expression);
    const auto facts=native_expression_properties(*native);
    return facts.foldable && facts.consistent && !facts.volatile_expression;
}
std::optional<c::AnnotatedType> NativeInlineTableEvaluator::common_type(const c::Expression::Children &column) const {
    CatalystExpressionCompiler compiler(*connection(),c::AttributeSeq({}));
    std::vector<c::AnnotatedType> inputs;
    std::vector<duckdb::LogicalType> types;
    for (const auto &e:column) {
        inputs.emplace_back(e->data_type(),e->type_annotations());
        if (e->tree_pattern_bits().contains_pattern(c::TreePattern::CURRENT_LIKE)) types.push_back(e->data_type());
        else {
            auto native=compiler.compile(c::EvalHelper::prepare_for_eval(e));
            types.push_back(duckdb::ExpressionBinder::GetExpressionReturnType(*native));
        }
    }
    std::optional<duckdb::LogicalType> target;
    connection()->context->RunFunctionInTransaction([&] {
        duckdb::LogicalType common(duckdb::LogicalType::SQLNULL);
        for (const auto &type:types) {
            duckdb::LogicalType next;
            if (!duckdb::LogicalType::TryGetMaxLogicalType(*connection()->context,common,type,next)) return;
            common=std::move(next);
        }
        target=duckdb::LogicalType::NormalizeType(common);
    });
    if (!target) return {};
    return c::AnnotatedType(*target,c::merge_common_type_annotations(*target,inputs));
}
c::Expression::Ptr NativeInlineTableEvaluator::cast(const c::Expression::Ptr &e,const c::AnnotatedType &target) const {
    CatalystExpressionCompiler compiler(*connection(),c::AttributeSeq({}));
    auto access = execution::CurrentAccess::get();
    return compiler.bind_cast(c::NodeFactory<c::Cast>::make(access,e,target.native_type,c::CastMode::Native,
        std::optional<c::NativeCastBinding>{},target.annotations));
}
execution::PlanningBorrow<const c::LocalRelationData> NativeInlineTableEvaluator::evaluate(const c::ResolvedInlineTable &table) const {
    const auto output = table.output();
    const auto rows = table.rows();
    duckdb::vector<duckdb::LogicalType> types;
    for (const auto &a : output) types.push_back(a->data_type());
    for (const auto &row : rows) {
        if (row.size() != output.size()) throw c::CatalystInternalError("ResolvedInlineTable row/output width mismatch", table.origin());
        for (size_t col = 0; col < row.size(); ++col) {
            if (!row[col]->resolved() || !row[col]->data_type().EqualsIncludingCollation(types[col]))
                throw c::CatalystInternalError("ResolvedInlineTable expression/output type mismatch", table.origin());
        }
    }
    CatalystExpressionCompiler compiler(*connection(), c::AttributeSeq({}));
    std::vector<duckdb::unique_ptr<duckdb::DataChunk>> chunks;
    for (size_t start = 0; start < rows.size(); start += STANDARD_VECTOR_SIZE) {
        auto chunk = duckdb::make_uniq<duckdb::DataChunk>();
        chunk->Initialize(*connection()->context, types);
        const auto count = std::min<size_t>(STANDARD_VECTOR_SIZE, rows.size() - start);
        for (size_t row = start; row < start + count; ++row) {
            for (size_t col = 0; col < types.size(); ++col) {
                const auto &expression = rows[row][col];
                auto fail = [&](const std::exception &error, c::PlanningFailureHandle cause) -> void {
                    throw c::AnalysisException("INVALID_INLINE_TABLE.FAILED_SQL_EXPRESSION_EVALUATION", "42000",
                        {{"sqlExpr", c::AnyTreeNode::quote_json(expression->sql())}}, table.origin(),
                        error.what(), std::move(cause));
                };
                try {
                    auto value = compiler.evaluate_constant(c::EvalHelper::prepare_for_eval(expression));
                    chunk->data[col].Append(value);
                } catch (const std::bad_alloc &) { throw; }
                  catch (const Cancelled &) { throw; }
                  catch (const duckdb::Exception &error) {
                    const auto type = duckdb::ErrorData(error).Type();
                    if (type == duckdb::ExceptionType::INTERRUPT || type == duckdb::ExceptionType::OUT_OF_MEMORY ||
                        type == duckdb::ExceptionType::FATAL) throw;
                    auto access = execution::CurrentAccess::get();
                    auto cause = type == duckdb::ExceptionType::CONVERSION
                        ? capture_native_conversion_cause(access, std::current_exception())
                        : c::PlanningFailure::export_handle(access, c::PlanningFailure::capture(access, std::current_exception()));
                    fail(error, std::move(cause));
                } catch (const std::exception &error) {
                    auto access = execution::CurrentAccess::get();
                    fail(error, c::PlanningFailure::export_handle(access,
                        c::PlanningFailure::capture(access, std::current_exception())));
                }
            }
        }
        chunk->SetChildCardinality(count);
        chunks.push_back(std::move(chunk));
    }
    std::vector<std::reference_wrapper<duckdb::DataChunk>> references;
    for (const auto &chunk : chunks) references.push_back(*chunk);
    return catalyst_local_relation_data(std::make_shared<NativeLocalRelationData>(connection_lease(), std::move(types), references));
}
} // namespace cspark
