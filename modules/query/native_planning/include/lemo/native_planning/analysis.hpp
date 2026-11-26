#pragma once
#include "lemo/plan/native_analysis.hpp"
#include <memory>
namespace lemo {
class NativePlanningRuntime;
// Metadata-only Binder pass. Never optimizes, lowers Stages or reads source files.
NativeAnalysisResult analyze_native_query(const NativeAnalysisRequest &,const TableCatalog &,
    const std::shared_ptr<NativePlanningRuntime> & = {});
}
