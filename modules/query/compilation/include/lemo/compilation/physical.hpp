#pragma once
// Static physical compilation entry. Factories supply native encoding; this
// API neither observes selected outputs nor owns live query installation.
#include "lemo/plan/physical_lowering.hpp"
#include "lemo/compilation/execution_regions.hpp"
#include "lemo/compilation/adaptive_compilation.hpp"
#include "lemo/compilation/table_output.hpp"
