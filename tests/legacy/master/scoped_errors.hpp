#pragma once
#include "cspark/common/expression.hpp"
namespace cspark {
struct ScopedErrorValue {
    Expression value;
    Expression error;
    bool deferred=false;
};
// Split the three explicit compatibility guards into a total candidate and
// an error category. CASE/COALESCE/Boolean controls retain their demand order.
ScopedErrorValue lift_scoped_errors(const Expression &expression);
Expression first_scoped_error(Expression left,Expression right);
}
