// Apache Spark 4.0.1 expressions.scala:670-748 source type identities,
// fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/expressions/expression.hpp"
#include <optional>
namespace lemo::catalyst {
// Minimal source roles required by the optimizer's closed type allowlist.
// These interfaces are NOT implementations of the corresponding expressions:
// no constructor, native function, replacement, evaluator or parser registration
// is supplied. A native expression owner must supply its real immutable shape,
// metadata, copy/GC contract and execution qualification before producing one.
// Matching a display name or a generic callable never confers these roles.
class Base64 {
public:
    virtual ~Base64() = default;
    virtual bool chunk_base64() const = 0;
};
class TryEval { public: virtual ~TryEval() = default; };
class GetDateField { public: virtual ~GetDateField() = default; };
class LastDay { public: virtual ~LastDay() = default; };
class ExtractIntervalPart { public: virtual ~ExtractIntervalPart() = default; };
class ArraySetLike { public: virtual ~ArraySetLike() = default; };
class AddMonths { public: virtual ~AddMonths() = default; };
class DateAddYMInterval { public: virtual ~DateAddYMInterval() = default; };
class DateDiff { public: virtual ~DateDiff() = default; };
class FindInSet { public: virtual ~FindInSet() = default; };
class DateAddInterval {
public:
    virtual ~DateAddInterval() = default;
    virtual std::optional<std::string> time_zone_id() const = 0;
    virtual bool ansi_enabled() const = 0;
};
class TimestampAddYMInterval {
public:
    virtual ~TimestampAddYMInterval() = default;
    virtual std::optional<std::string> time_zone_id() const = 0;
};
class TimeAdd {
public:
    virtual ~TimeAdd() = default;
    virtual std::optional<std::string> time_zone_id() const = 0;
};
// Source BinaryPredicate.unapply recognizes exactly ByteArrayMethods'
// two-argument contains/startsWith/endsWith StaticInvoke. A native producer
// must represent that same intrinsic identity, not an arbitrary UDF name.
// JVM class/method invocation is deliberately not an execution protocol here.
class BinaryPredicate {
public:
    enum class Kind { Contains, StartsWith, EndsWith };
    virtual ~BinaryPredicate() = default;
    virtual Kind binary_predicate_kind() const = 0;
    virtual Expression::Children arguments() const = 0;
};
} // namespace lemo::catalyst
