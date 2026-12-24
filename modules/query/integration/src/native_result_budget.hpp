#pragma once
#include "lemo/common/schema.hpp"

namespace lemo::native_result_stage_detail {
// Admission weights for retained data, not allocator/RSS measurements.
// Debit expanded inputs separately: one file may carry a full read schema.
class Budget {
public:
    explicit Budget(size_t bytes) : remaining_(bytes) {}
    bool charge(size_t count, size_t width = 1) {
        if (!width || count > remaining_ / width) return false;
        remaining_ -= count * width;
        return true;
    }
    template<class T> bool array(const std::vector<T> &items) {
        return charge(items.size(), sizeof(T));
    }
    bool schema(const LogicalSchema &fields) {
        if (!array(fields)) return false;
        for (const auto &field : fields)
            if (!charge(field.name.size())) return false;
        return true;
    }
    bool schema(const StorageSchema &fields) {
        if (!array(fields)) return false;
        for (const auto &field : fields)
            if (!field.type.children.empty() || !field.type.child_names.empty() ||
                    !charge(field.name.size())) return false;
        return true;
    }
private:
    size_t remaining_;
};
} // namespace lemo::native_result_stage_detail
