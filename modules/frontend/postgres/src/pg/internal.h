#ifndef LEMO_PG_INTERNAL_H
#define LEMO_PG_INTERNAL_H
#include <postgres.h>
#include "lemo/frontend/pg_bridge.h"
#include <access/table.h>
#include <access/reloptions.h>
#include <access/xact.h>
#include <access/xlog.h>
#include <catalog/pg_foreign_table_d.h>
#include <catalog/pg_class_d.h>
#include <catalog/pg_collation_d.h>
#include <catalog/pg_namespace_d.h>
#include <catalog/pg_type_d.h>
#include <commands/defrem.h>
#include <executor/executor.h>
#include <foreign/fdwapi.h>
#include <foreign/foreign.h>
#include <fmgr.h>
#include <lib/stringinfo.h>
#include <miscadmin.h>
#include <nodes/extensible.h>
#include <nodes/makefuncs.h>
#include <nodes/nodeFuncs.h>
#include <optimizer/pathnode.h>
#include <optimizer/planmain.h>
#include <optimizer/planner.h>
#include <optimizer/restrictinfo.h>
#include <parser/analyze.h>
#include <storage/latch.h>
#include <tcop/utility.h>
#include <tcop/portal_engine.h>
#include <tcop/pquery.h>
#include <utils/portal.h>
#if PG_PORTAL_ENGINE_ABI != 2
#error "lemo requires the patched PostgreSQL Portal engine ABI"
#endif
#include <tcop/tcopprot.h>
#include <utils/builtins.h>
#include <utils/date.h>
#include <utils/datum.h>
#include <utils/datetime.h>
#include <utils/guc.h>
extern char *lemo_write_operation;
char *lemo_pg_write_scope(void);
#include <utils/lsyscache.h>
#include <utils/memutils.h>
#include <utils/pg_locale.h>
#include <utils/rel.h>
#include <utils/wait_event.h>

bool lemo_pg_schema_utility(PlannedStmt *,const char *,bool,ProcessUtilityContext,ParamListInfo,QueryEnvironment *,DestReceiver *,QueryCompletion *,ProcessUtility_hook_type);
void lemo_pg_register_ddl(void);
void lemo_pg_projection_changed(void);
void lemo_pg_register_plan_reuse(void);
List *lemo_pg_simple_plan(RawStmt *raw, const char *text);
extern bool lemo_pg_control_command;
extern char *lemo_master_endpoint;
extern int lemo_result_retention_ms;
extern int lemo_partition_count, lemo_batch_rows, lemo_batch_bytes;
void lemo_pg_unsupported(const char *message) pg_attribute_noreturn();
void lemo_pg_unsupported_at(const char *message,const char *file,const char *function,int line) pg_attribute_noreturn();
#define lemo_pg_unsupported(message) lemo_pg_unsupported_at(message,__FILE__,__func__,__LINE__)
void lemo_pg_abi_error(const LemoPgError *error) pg_attribute_noreturn();
void lemo_pg_wait_fd(int fd);
bool lemo_pg_mapped(Oid relid);
const char *lemo_pg_mapped_source(Oid relid);
const char *lemo_pg_mapped_table_id(Oid relid);
bool lemo_pg_business(Query *query);
bool lemo_pg_integer_series(Node *node);
bool lemo_pg_generator(Node *node);
bool lemo_pg_local_guard(Node *node, void *context);
void lemo_pg_check_parameters(Query *query);
Oid lemo_pg_output_type(uint32_t type);
int32 lemo_pg_output_typmod(const LemoPgField *field);
void *lemo_pg_read_sources(const char **names, uint32_t count);
/* Registered once at module startup. Called for preparation and cached execution. */
typedef enum LemoPgAdmissionPhase {
    LEMO_PG_ADMISSION_PREPARE,
    LEMO_PG_ADMISSION_EXECUTE
} LemoPgAdmissionPhase;
typedef void (*LemoPgAdmissionHook)(LemoPgAdmissionPhase phase, Query *query, PlannedStmt *planned);
extern LemoPgAdmissionHook lemo_pg_admission_hook;
void lemo_pg_check_function_permissions(List *functions);
PlannedStmt *lemo_pg_plan_business(Query *query, const char *text, int options, ParamListInfo params, planner_hook_type previous);
char *lemo_pg_adapt_plan(PlannedStmt *plan, ParamListInfo params);
/* Caller frees the C++ handle with lemo_pg_plan_free, including PG errors. */
void *lemo_pg_adapt_owned_plan(PlannedStmt *plan, ParamListInfo params);
void lemo_pg_register_runtime(void);
void lemo_pg_prepare_native_query(ParseState *pstate,Query *query);
void lemo_pg_capture_function_permissions(Query *query,bool rewritten);
void *lemo_pg_describe_native(const LemoPgQuery *query);
#endif
