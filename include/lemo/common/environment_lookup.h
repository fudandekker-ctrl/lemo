#pragma once
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include "lemo/common/parameter_names.h"

/* C-compatible lookup also used by the PostgreSQL trace observer. */
typedef struct { const char *value; const char *error; } LemoEnvironmentValue;
static inline const char *lemo_boolean_value(const char *value, const char *style, int canonical) {
    if (!*style) return value;
    if (!canonical) {
        if (strcmp(style,"presence")==0) return "1";
        if (strcmp(style,"exact_one")==0) return strcmp(value,"1")==0 ? "1" : "0";
        if (strcmp(style,"loose")==0) return strcmp(value,"0")==0 ? "0" : "1";
        return value;
    }
    if (strcmp(value,"true")==0 || strcmp(value,"on")==0 || strcmp(value,"1")==0)
        return strcmp(style,"word")==0 ? "true" : "1";
    if (strcmp(value,"false")==0 || strcmp(value,"off")==0 || strcmp(value,"0")==0)
        return strcmp(style,"word")==0 ? "false" : "0";
    return NULL;
}
static inline LemoEnvironmentValue lemo_environment_lookup(const char *name) {
    LemoEnvironmentValue result = {NULL,NULL};
    const char *suffix = NULL, *old_suffix, *style = "";
    size_t i;
    char spelling[160];
    int variant, found = 0;
    if (strncmp(name,"LEMO_",5)==0) suffix=name+5;
    else if (strncmp(name,"CSPARK_",7)==0) suffix=name+7;
    else { result.value=getenv(name); return result; }
    old_suffix=suffix;
    for (i=0;i<sizeof(lemo_environment_names)/sizeof(lemo_environment_names[0]);++i) {
        const LemoParameterName *entry=&lemo_environment_names[i];
        if (strcmp(suffix,entry->old_name)==0 || strcmp(suffix,entry->name)==0) {
            old_suffix=entry->old_name;suffix=entry->name;style=entry->style;break;
        }
    }
    for (variant=0;variant<4;++variant) {
        const char *value, *normalized;
        int canonical=variant<2;
        if (!canonical && strcmp(suffix,old_suffix)==0) continue;
        snprintf(spelling,sizeof(spelling),"%s%s",variant%2 ? "CSPARK_" : "LEMO_",canonical ? suffix : old_suffix);
        value=getenv(spelling);
        if (!value) continue;
        normalized=lemo_boolean_value(value,style,canonical);
        if (!normalized) { result.error="invalid boolean environment setting";return result; }
        if (found && strcmp(result.value,normalized)!=0) {
            result.error="conflicting environment settings";return result;
        }
        result.value=normalized;found=1;
    }
    if (result.value && strcmp(style,"presence")==0 && strcmp(result.value,"0")==0) result.value=NULL;
    return result;
}
