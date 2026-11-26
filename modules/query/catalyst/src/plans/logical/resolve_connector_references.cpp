// Pure plan reference binding shared with execution V2ExpressionUtils.
#include "lemo/catalyst/plans/logical/resolve_connector_references.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <duckdb/common/identifier.hpp>
namespace lemo::catalyst {
PlanningBorrow<const NamedExpression> resolve_connector_reference(const connector::NamedReference &reference, LogicalPlan::Ptr query) {
    if (!query) throw std::invalid_argument("connector reference requires actual query");
    const bool sensitive = sql::internal::SQLConf::get()->case_sensitive_analysis();
    AttributeSeq::Resolver resolver = [sensitive](const std::string &left, const std::string &right) {
        return sensitive ? left == right : duckdb::Identifier(left) == duckdb::Identifier(right);
    };
    auto resolved = query->resolve(reference.field_names(), resolver);
    if (!resolved) {
        std::string output;
        for (auto attribute : query->output()) {
            if (!output.empty()) output += ',';
            output += attribute->name();
        }
        throw AnalysisException("_LEGACY_ERROR_TEMP_1137", "42703",
            {{"name", reference.describe()}, {"outputStr", output}}, Origin{},
            "Cannot resolve " + reference.describe() + " among " + output);
    }
    return resolved;
}
std::vector<PlanningBorrow<const NamedExpression>> resolve_connector_references(const ConnectorReferences &references,
        LogicalPlan::Ptr plan) {
    std::vector<PlanningBorrow<const NamedExpression>> result;
    for (const auto &reference : references) {
        if (!reference) throw std::invalid_argument("missing connector NamedReference");
        result.push_back(resolve_connector_reference(*reference, plan));
    }
    return result;
}
}
