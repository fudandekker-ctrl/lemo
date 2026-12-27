#pragma once

#include <ranges>
#include <utility>

namespace iceberg::lemo_ranges {

#if defined(__cpp_lib_ranges_to_container) && __cpp_lib_ranges_to_container >= 202202L
using std::ranges::to;
#else
// Only the pipe forms in the pinned Iceberg sources. In particular, as_rvalue
// must transfer ownership and string_view must explicitly construct string.
template <class Container>
struct Collector {
    template <std::ranges::input_range Range>
    friend Container operator|(Range &&range, Collector) {
        Container result;
        if constexpr (std::ranges::sized_range<Range>) {
            result.reserve(std::ranges::size(range));
        }
        for (auto &&item : range) {
            if constexpr (requires { result.emplace_back(std::forward<decltype(item)>(item)); }) {
                result.emplace_back(std::forward<decltype(item)>(item));
            } else {
                result.insert(result.end(), std::forward<decltype(item)>(item));
            }
        }
        return result;
    }
};

template <class Container>
constexpr auto to() {
    return Collector<Container>{};
}

template <template <class...> class Container>
struct DeducedCollector {
    template <std::ranges::input_range Range>
    friend auto operator|(Range &&range, DeducedCollector) {
        return std::forward<Range>(range) | to<Container<std::ranges::range_value_t<Range>>>();
    }
};

template <template <class...> class Container>
constexpr auto to() {
    return DeducedCollector<Container>{};
}
#endif

} // namespace iceberg::lemo_ranges
