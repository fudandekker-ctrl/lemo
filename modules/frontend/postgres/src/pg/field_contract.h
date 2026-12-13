#ifndef LEMO_PG_FIELD_CONTRACT_H
#define LEMO_PG_FIELD_CONTRACT_H
#include <stdint.h>
#include <string.h>
#include <catalog/pg_type_d.h>
#include "lemo/frontend/pg_bridge.h"

/* Pure backend policy shared with direct UT. PG wrappers still own ERROR. */
static inline uint32_t lemo_pg_owned_type_oid(uint32_t type) {
    switch(type) {
    case 0:return INT8OID;case 1:return NUMERICOID;case 2:return BOOLOID;
    case 3:return TEXTOID;case 4:return DATEOID;case 7:return INT2OID;
    case 5:return INT4OID;case 8:return FLOAT4OID;case 6:return FLOAT8OID;
    case 9:return UUIDOID;case 10:return BYTEAOID;case 11:return TIMESTAMPOID;
    case 12:return TIMEOID;case 13:return TIMESTAMPTZOID;
    case 14:case 15:return INT2OID;case 16:return INT4OID;
    case 17:return INT8OID;case 18:return NUMERICOID;default:return 0;
    }
}
static inline int32_t lemo_pg_declared_field_typmod(const LemoPgField *field,uint32_t header_size) {
    if(field->type==1)return ((field->precision<<16)|field->scale)+header_size;
    return -1;
}
static inline int32_t lemo_pg_public_field_typmod(const LemoPgField *field,uint32_t header_size) {
    return field->type==18?(20<<16)+header_size:lemo_pg_declared_field_typmod(field,header_size);
}
static inline int lemo_pg_valid_write_operation(const char *value) {
    return !value || (strlen(value)==32 && strspn(value,"0123456789abcdef")==32);
}
/* Values describe PG admission decisions; error reporting stays in runtime.c. */
static inline int lemo_pg_read_execution_policy(int read_committed,int in_transaction,int read_only) {
    if(!read_committed)return 1;
    if(in_transaction && !read_only)return 2;
    return 0;
}
static inline int lemo_pg_write_execution_allowed(int read_committed,int in_transaction,int read_only) {
    return read_committed && !in_transaction && !read_only;
}
static inline int lemo_pg_scalar_has_nul(const char *value,uint32_t bytes) {
    return memchr(value,'\0',bytes)!=NULL;
}
static inline int lemo_pg_ddl_identity_matches(const char *operation,const char *mapping,
    const char *source,const char *table,const char *expected_operation,const char *expected_mapping,
    const char *expected_source,const char *expected_table) {
    return !strcmp(operation,expected_operation) && !strcmp(mapping,expected_mapping) &&
        !strcmp(source,expected_source) && !strcmp(table,expected_table);
}

#endif
