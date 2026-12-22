#pragma once
#include "lemo/plan/native_query.hpp"
#include <functional>

namespace lemo {
// Visit descriptor roots, including absent slots. Children and lexical
// references remain the responsibility of the caller.
void visit_native_block_expressions(const NativeQueryBlock &, const std::function<void(const Expression &)> &);
} // namespace lemo
