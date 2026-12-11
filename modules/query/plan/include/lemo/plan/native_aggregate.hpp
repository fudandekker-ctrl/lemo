#pragma once
#include <cstddef>
#include <stdexcept>
#include <string>

namespace lemo {
// Source RegrCount is replaced by Count over its numeric pair before this
// native contract. The other regression functions retain native kernels.
inline bool native_regression_aggregate(const std::string &name) {
    return name=="regr_avgx" || name=="regr_avgy" || name=="regr_slope" || name=="regr_intercept" ||
        name=="regr_r2" || name=="regr_sxx" || name=="regr_syy" || name=="regr_sxy";
}
inline bool native_bitwise_aggregate(const std::string &name) {
    return name=="bit_and" || name=="bit_or" || name=="bit_xor";
}
inline bool native_extremum_by_aggregate(const std::string &name) {
    // Spark MinBy/MaxBy retain NULL values at a non-NULL winning ordering.
    return name=="arg_min_null" || name=="arg_max_null";
}
// Names and arity only: native Binder owns argument and result typing.
inline void native_aggregate_contract(const std::string &name, size_t arguments, bool distinct) {
    if(name=="count_star") {
        if(arguments || distinct)throw std::invalid_argument("native count_star arguments/distinct");
        return;
    }
    const bool pair=name=="covar_samp" || name=="covar_samp_nan" || name=="covar_pop" || name=="corr" || name=="corr_null" ||
        native_regression_aggregate(name) || native_extremum_by_aggregate(name);
    const bool single=name=="count" || name=="sum" || name=="avg" || name=="min" || name=="max" ||
        name=="stddev_samp" || name=="stddev_samp_nan" || name=="stddev_pop" || name=="var_samp" || name=="var_samp_nan" || name=="var_pop" || name=="kurtosis_pop" || name=="kurtosis_pop_nan" || name=="skewness_pop" || name=="skewness_pop_nan" || name=="product" ||
        name=="bool_and" || name=="bool_or" || name=="collect_list" || name=="collect_set" || native_bitwise_aggregate(name);
    // The Catalyst binder consumes the third argument as a literal policy.
    const bool paired_policy = (name == "corr" || name == "covar_samp") && arguments == 3;
    const bool first_last_policy = (name == "first" || name == "last") && (arguments == 1 || arguments == 2);
    if((pair && arguments==2) || (single && arguments==1) || paired_policy || first_last_policy)return;
    throw std::invalid_argument("unsupported native aggregate name/arity");
}
// Metadata compatibility only; actual DuckDB aggregate/window contracts stay unchanged.
inline bool native_count_compat(const std::string &name, size_t arguments) {
    return (name=="count" && arguments>=2 && arguments<=100) || (name=="regr_count" && arguments==2);
}
inline bool native_value_window(const std::string &name) {
    return name=="lag" || name=="lead" || name=="first_value" || name=="last_value" || name=="nth_value" || name=="ntile";
}
inline bool native_extended_window(const std::string &name, bool filter) {
    return filter || native_value_window(name) || (name!="row_number" && name!="rank" && name!="dense_rank" && name!="percent_rank" && name!="cume_dist" && name!="count_star" && name!="count" && name!="sum" && name!="min" && name!="max" && name!="avg");
}
inline void native_window_contract(const std::string &name, size_t arguments, bool filter) {
    const bool ranking=name=="row_number" || name=="rank" || name=="dense_rank" || name=="percent_rank" || name=="cume_dist";
    if(ranking || native_value_window(name)) {
        if(filter)throw std::invalid_argument("FILTER requires aggregate window");
        const bool valid=ranking?arguments==0:(name=="lag" || name=="lead")?arguments>=1 && arguments<=3:name=="nth_value"?arguments==2:arguments==1;
        if(!valid)throw std::invalid_argument("native window argument count");
    } else if(name=="any_value") {
        // The resolved native First with ignore-nulls has only the value child.
        if(arguments!=1)throw std::invalid_argument("native AnyValue Window argument count");
    } else native_aggregate_contract(name,arguments,false);
}
} // namespace lemo
