#pragma once
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include "lemo/common/parameter_names.h"

/* C-compatible lookup also used by the PostgreSQL trace observer. */
typedef struct {
    const char *value;
    const char *error;
    const char *retired_suffix;
    const char *replacement_suffix;
} LemoEnvironmentValue;
static inline const char *lemo_boolean_value(const char *value, const char *style) {
    if (!*style) return value;
    if (strcmp(value,"true")==0 || strcmp(value,"on")==0 || strcmp(value,"1")==0)
        return strcmp(style,"word")==0 ? "true" : "1";
    if (strcmp(value,"false")==0 || strcmp(value,"off")==0 || strcmp(value,"0")==0)
        return strcmp(style,"word")==0 ? "false" : "0";
    return NULL;
}
static inline LemoEnvironmentValue lemo_environment_lookup(const char *name) {
    LemoEnvironmentValue result = {NULL,NULL,NULL,NULL};
    const char *style = "";
    size_t i;
    char spelling[160];
    if (strncmp(name,"LEMO_",5)!=0) { result.value=getenv(name); return result; }
    for (i=0;i<sizeof(lemo_environment_names)/sizeof(lemo_environment_names[0]);++i) {
        const LemoParameterName *entry=&lemo_environment_names[i];
        if (strcmp(entry->old_name,entry->name)!=0) {
            snprintf(spelling,sizeof(spelling),"LEMO_%s",entry->old_name);
            if (getenv(spelling) || strcmp(name,spelling)==0) {
                result.error="retired environment setting";
                result.retired_suffix=entry->old_name;
                result.replacement_suffix=entry->name;
                return result;
            }
        }
        if (strcmp(name+5,entry->name)==0) style=entry->style;
    }
    result.value=getenv(name);
    if (result.value) {
        result.value=lemo_boolean_value(result.value,style);
        if (!result.value) { result.error="invalid boolean environment setting"; return result; }
        /* Presence consumers still use NULL to represent the disabled setting. */
        if (strcmp(style,"presence")==0 && strcmp(result.value,"0")==0) result.value=NULL;
    }
    return result;
}
