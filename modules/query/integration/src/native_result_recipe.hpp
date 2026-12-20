#pragma once
#include <memory>
#include <optional>

namespace lemo {
namespace execution {
class PlanningOwnerAccess;
template<class T> class PlanningBorrow;
class QueryExecutionSession;
}
namespace sql::internal { class SQLConf; }
class PlanningRequestContext;
struct NativeJobCompilation;
struct NativeReadCompilationResult;
struct CompiledQuery;

// Opaque native values. Only the factory with the actual lowering proof may
// issue an entry. No planning root, transaction or execution callback escapes.
class NativeResultRecipe;
class NativeJobShape;
class NativeSparkContext;
std::shared_ptr<const NativeJobShape> capture_result_shape(const NativeJobCompilation &);
std::shared_ptr<const NativeJobCompilation> bind_result_shape(const NativeJobShape &,
    const std::shared_ptr<NativeSparkContext> &, const CompiledQuery &);
std::shared_ptr<const NativeResultRecipe> capture_result_recipe(
    const NativeReadCompilationResult &, const std::shared_ptr<sql::internal::SQLConf> &);
std::optional<NativeReadCompilationResult> bind_result_recipe(const NativeResultRecipe &,
    execution::PlanningOwnerAccess &, execution::PlanningBorrow<const execution::QueryExecutionSession>,
    const std::shared_ptr<NativeSparkContext> &, PlanningRequestContext);
} // namespace lemo
