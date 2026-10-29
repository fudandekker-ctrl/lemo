#pragma once
#include <cstddef>
#include <stdexcept>
#include <string>

namespace cspark {
// Names and arity only: native Binder owns argument and result typing.
inline void native_aggregate_contract(const std::string &name, size_t arguments, bool distinct) {
    if(name=="count_star") {
        if(arguments || distinct)throw std::invalid_argument("native count_star arguments/distinct");
        return;
    }
    const bool pair=name=="covar_samp" || name=="covar_pop" || name=="corr" || name=="regr_avgx" || name=="regr_avgy";
    const bool single=name=="count" || name=="sum" || name=="avg" || name=="min" || name=="max" ||
        name=="stddev_samp" || name=="stddev_pop" || name=="var_samp" || name=="var_pop" ||
        name=="bool_and" || name=="bool_or";
    if((pair && arguments==2) || (single && arguments==1))return;
    throw std::invalid_argument("unsupported native aggregate name/arity");
}
} // namespace cspark
