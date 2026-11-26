#include "lemo/execution/collected_plan_result.hpp"
#include <algorithm>
namespace lemo::execution {
CollectedPlanResult::Ptr CollectedPlanResult::slice(uint64_t offset, uint64_t count) const {
    if (offset > row_count() || count > row_count() - offset)
        throw std::out_of_range("completed result slice exceeds its immutable row domain");
    if (offset == 0 && count == row_count()) return local_self<CollectedPlanResult>();
    auto access = catalyst::CurrentAccess::get();
    const auto sliced = data()->slice(offset, count);
    if (!sliced || sliced->row_count() != count || sliced->types().size() != types().size())
        throw std::logic_error("completed result slice provider changed its row or column domain");
    for (size_t i = 0; i < types().size(); ++i)
        if (!types()[i].EqualsIncludingCollation(sliced->types()[i]))
            throw std::logic_error("completed result slice provider changed its native types");
    return catalyst::NodeFactory<CollectedPlanResult>::make(access, sliced);
}
CollectedPlanResult::Ptr CollectedPlanResult::take(int32_t count) const {
    return slice(0, count <= 0 ? 0 : std::min(uint64_t(count), row_count()));
}
CollectedPlanResult::Ptr CollectedPlanResult::tail(int32_t count) const {
    const auto size = count <= 0 ? 0 : std::min(uint64_t(count), row_count());
    return slice(row_count() - size, size);
}
} // namespace lemo::execution
