#pragma once
#include "cspark/common/expression.hpp"
#include <stdexcept>

namespace cspark {
// The native builder accepts public value functions only. Internal legacy
// demand/partition guards require their owning relational lowering instead.
inline ScalarContract native_scalar_contract(const std::string &name, size_t arguments) {
    if(name.rfind("__cspark_",0)==0)throw std::invalid_argument("private scalar in native Query");
    const auto contract=name=="round_even"?
        ScalarContract{"round_even","round_even",1,1,ScalarFamily::Round,false}:scalar_contract(name);
    if(arguments<contract.min_args || arguments>contract.max_args)
        throw std::invalid_argument("native scalar function arity");
    return contract;
}
} // namespace cspark
