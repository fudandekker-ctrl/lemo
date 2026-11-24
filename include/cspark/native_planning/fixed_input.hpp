#pragma once
#include "cspark/native_planning/task.hpp"
#include <functional>
namespace cspark {
class NativeFixedInputPartition;
// Compilation phase wrapper, not a second input protocol. Only the factory can
// form it from an already selected partition; unresolved URIs cannot be passed
// directly to restore_native_task as if they were located files.
class NativeFixedInputUris final {
public:
    using LocationResolver = std::function<std::string(const std::string &)>;
    const std::vector<std::string> &selected_uris() const { return input_.locations; }
    uint32_t native_port() const noexcept { return input_.port; }
    NativeFileInput resolve_locations(const LocationResolver &) const;
private:
    friend NativeFixedInputUris native_fixed_uri_input(const NativeFixedInputPartition &, uint32_t);
    explicit NativeFixedInputUris(NativeFileInput input) : input_(std::move(input)) {}
    const NativeFileInput input_;
};
NativeFixedInputUris native_fixed_uri_input(const NativeFixedInputPartition &, uint32_t native_port);
}
