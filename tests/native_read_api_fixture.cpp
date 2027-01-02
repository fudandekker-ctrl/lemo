#include "lemo/cli/native_read_planning.hpp"
#include <type_traits>

namespace lemo { class NativeReadSession; class NativeFixedInput; class NativeResultPlanBinding; struct NativeRDDExecution; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::NativeReadSession>::value, "read API must not expose its Session implementation");
static_assert(!Complete<lemo::NativeFixedInput>::value, "read API must not expose the fixed-scan implementation");
static_assert(sizeof(lemo::NativeReadSessionOptions) > 0, "read configuration remains a complete public value");
static_assert(!Complete<lemo::NativeResultPlanBinding>::value, "read API must not expose lowering proofs");
static_assert(!Complete<lemo::NativeRDDExecution>::value, "read API must not expose internal lowering products");
static_assert(std::is_same_v<decltype(&lemo::NativeReadPlanningApplication::compile),
    lemo::NativeReadCompilationResult (lemo::NativeReadPlanningApplication::*)(const lemo::NativeQuery &,
        lemo::TableCatalog, std::shared_ptr<lemo::sql::internal::SQLConf>, lemo::NativeReadPlanningApplication::Configure,
        lemo::physical::PlanIdentity, lemo::physical::SessionId, const lemo::PlanningCheck &,
        const std::optional<lemo::StorageSchema> &, lemo::PlanningJobExecutor *, bool, bool) const>,
    "read application must export only its public compilation result");
int main() {
    auto volatile check_request = &lemo::native_preparation_detail::check_read_request;
    auto volatile prepare = &lemo::native_preparation_detail::prepare_standard_read;
    auto volatile execute = &lemo::NativeReadPlanningApplication::compile;
    // The real read entry also supplies the existing non-inline value APIs;
    // the separate result-header fixture only checks structural completeness.
    auto volatile schema_type = &lemo::catalyst::PlanSchema::data_type;
    auto volatile next_expr = &lemo::catalyst::ExprId::new_expr_id;
    auto volatile metadata_empty = &lemo::catalyst::Metadata::empty;
    return check_request && prepare && execute && schema_type && next_expr && metadata_empty ? 0 : 1;
}
