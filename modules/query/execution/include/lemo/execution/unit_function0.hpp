/*
 * Scala (https://www.scala-lang.org)
 *
 * Copyright EPFL and Lightbend, Inc. dba Akka
 *
 * Licensed under Apache License 2.0
 * (http://www.apache.org/licenses/LICENSE-2.0).
 *
 * See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership.
 */
// Managed C++ representation of scala.Function0[Unit], Scala 2.13.16
// (the version fixed by Spark 4.0.1). This is a function value, not a SparkPlan.
#pragma once
#include "lemo/execution/planning_heap.hpp"
#include <string>

namespace lemo::execution {
class UnitFunction0 : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const UnitFunction0>;
    virtual void apply() const = 0;
    virtual std::string to_string() const { return "<function0>"; }
protected:
    explicit UnitFunction0(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
} // namespace lemo::execution
