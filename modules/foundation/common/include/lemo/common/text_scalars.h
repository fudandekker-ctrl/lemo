#pragma once

/* Common expression identity, public spelling, native spelling, public arity
 * and family. Consumers supply their own syntax and binding policies. */
#define LEMO_MAPPED_TEXT_SCALARS(X) \
    X(Repeat, "repeat", "repeat", 2, 2, TextRepeat) \
    X(ConcatWs, "concat_ws", "concat_ws", 1, 10000, TextConcatWs) \
    X(Lpad, "lpad", "lpad", 2, 3, TextPad) \
    X(Rpad, "rpad", "rpad", 2, 3, TextPad) \
    X(Trim, "btrim", "trim", 1, 2, TextTransform) \
    X(Ltrim, "ltrim", "ltrim", 1, 2, TextTransform) \
    X(Rtrim, "rtrim", "rtrim", 1, 2, TextTransform) \
    X(Replace, "replace", "replace", 3, 3, TextTransform) \
    X(Instr, "strpos", "strpos", 2, 2, TextPosition) \
    X(Reverse, "reverse", "reverse", 1, 1, TextTransform) \
    X(Left, "left", "left", 2, 2, TextSlice) \
    X(Right, "right", "right", 2, 2, TextSlice) \
    X(Substring, "substring", "substring", 2, 3, Substring)
