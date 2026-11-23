#pragma once
#include <cstdint>
namespace cspark::native_physical {
// One existing process-local compilation identity allocator, shared by both
// entry paths. This is neither an RDD/ExprId conversion nor a Stage/Task ID.
// Zero is never issued; exhaustion rejects without wrapping or reusing IDs.
uint64_t compilation_identity();
} // namespace cspark::native_physical
