#pragma once
#include "cspark/plan/native_analysis.hpp"
namespace cspark {
// Metadata-only Binder pass. Never optimizes, lowers Stages or reads source files.
NativeAnalysisResult analyze_native_query(const NativeAnalysisRequest &,const TableCatalog &);
}
