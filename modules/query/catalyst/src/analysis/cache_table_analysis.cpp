// Spark 4.0.1 v2Commands.scala:1458-1464, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#include "lemo/catalyst/plans/logical/cache_table.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
namespace lemo::catalyst {
LogicalPlan::Ptr CacheTableAsSelect::mark_as_analyzed(const AnalysisContext &context) const {
    const auto names=context.values().referred_temp_function_names;
    if (!names) throw std::logic_error("CacheTableAsSelect requires the actual analysis temporary-function name set");
    const auto captured=names->names();
    auto access=CurrentAccess::get();
    return NodeFactory<CacheTableAsSelect>::make(access,temp_view_name(),plan(),original_text(),is_lazy(),options(),true,
        std::vector<std::string>(captured.begin(),captured.end()));
}
}
