// Spark 4.0.1 SelectedField.scala; Apache-2.0.
#pragma once
#include "lemo/catalyst/expressions/expression.hpp"
#include "lemo/catalyst/expressions/struct_field.hpp"

namespace lemo::catalyst {

class SelectedField final {
public:
    static std::optional<StructField> unapply(Expression::Ptr);
};

} // namespace lemo::catalyst
