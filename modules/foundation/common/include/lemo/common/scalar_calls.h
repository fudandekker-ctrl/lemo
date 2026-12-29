#pragma once

#include "lemo/common/numeric_scalars.h"
#include "lemo/common/text_scalars.h"

/* The expression uses a different spelling from the SQL syntax. */
#define LEMO_DATE_EXTRACT_NAME "date_extract"
#define LEMO_CONCAT_OPERATOR_NAME "concat_operator"

/* Dedicated nodes also carry their own input and result adapters. */
#define LEMO_ADAPTED_SCALAR_CALLS(X) \
    X(Lower, "lower", "lower", 1, 1, TextCase) \
    X(Upper, "upper", "upper", 1, 1, TextCase) \
    X(Length, "length", "length", 1, 1, TextMeasure) \
    X(CharLength, "char_length", "length", 1, 1, TextMeasure) \
    X(OctetLength, "octet_length", "strlen", 1, 1, TextMeasure) \
    X(BitLength, "bit_length", "bit_length", 1, 1, TextMeasure) \
    X(Ascii, "ascii", "ascii", 1, 1, TextMeasure) \
    X(Chr, "chr", "chr", 1, 1, Character) \
    X(Concat, "concat", "concat", 1, 10000, TextConcat) \
    X(DateExtract, LEMO_DATE_EXTRACT_NAME, "date_part", 2, 2, DateExtract)

/* Only function calls belong here. Operators and internal adapters have
 * separate ingress rules even when they share a native implementation. */
#define LEMO_SCALAR_FUNCTIONS(X) \
    LEMO_MAPPED_TEXT_SCALARS(X) \
    LEMO_MAPPED_NUMERIC_SCALARS(X) \
    LEMO_ADAPTED_SCALAR_CALLS(X)
