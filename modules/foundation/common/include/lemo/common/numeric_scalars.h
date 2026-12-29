#pragma once

/* Operation, public spelling, native spelling, public arity and family.
 * Aliases share an operation. LOG also has a unary base-ten form. */
#define LEMO_MAPPED_NUMERIC_SCALARS(X) \
    X(Abs, "abs", "abs", 1, 1, Absolute) \
    X(Round, "round", "round", 1, 2, Round) \
    X(Floor, "floor", "floor", 1, 1, NumericIntegral) \
    X(Ceil, "ceil", "ceil", 1, 1, NumericIntegral) \
    X(Ceil, "ceiling", "ceil", 1, 1, NumericIntegral) \
    X(Trunc, "trunc", "trunc", 1, 2, Truncate) \
    X(Sqrt, "sqrt", "sqrt", 1, 1, NumericUnary) \
    X(Cbrt, "cbrt", "cbrt", 1, 1, NumericUnary) \
    X(Exp, "exp", "exp", 1, 1, NumericUnary) \
    X(Ln, "ln", "ln", 1, 1, NumericUnary) \
    X(Pow, "power", "pow", 2, 2, NumericBinary) \
    X(Pow, "pow", "pow", 2, 2, NumericBinary) \
    X(Log, "log", "log", 1, 2, NumericLogarithm) \
    X(Log10, "log10", "log10", 1, 1, NumericUnary) \
    X(Sign, "sign", "sign", 1, 1, NumericSign) \
    X(Mod, "mod", "%", 2, 2, Modulo)
