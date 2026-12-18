/*
 * Copyright Notice for
 * Proactive Data Containers (PDC) Software Library and Utilities
 * -----------------------------------------------------------------------------

 *** Copyright Notice ***

 * Proactive Data Containers (PDC) Copyright (c) 2017, The Regents of the
 * University of California, through Lawrence Berkeley National Laboratory,
 * UChicago Argonne, LLC, operator of Argonne National Laboratory, and The HDF
 * Group (subject to receipt of any required approvals from the U.S. Dept. of
 * Energy).  All rights reserved.

 * If you have questions about your rights to use or distribute this software,
 * please contact Berkeley Lab's Innovation & Partnerships Office at  IPO@lbl.gov.

 * NOTICE.  This Software was developed under funding from the U.S. Department of
 * Energy and the U.S. Government consequently retains certain rights. As such, the
 * U.S. Government has been granted for itself and others acting on its behalf a
 * paid-up, nonexclusive, irrevocable, worldwide license in the Software to
 * reproduce, distribute copies to the public, prepare derivative works, and
 * perform publicly and display publicly, and to permit other to do so.
 */

#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <sys/time.h>
#include <unistd.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <ctype.h>
#include <fcntl.h>
#include <inttypes.h>
#include <math.h>
#include <fts.h>

#include <sys/shm.h>
#include <sys/mman.h>

#include "mercury.h"
#include "mercury_macros.h"
#include "mercury_thread_pool.h"
#include "mercury_config.h"

#include "pdc_config.h"
#include "pdc_utlist.h"
#include "pdc_hash_table.h"
#include "pdc_interface.h"
#include "pdc_client_server_common.h"
#include "pdc_server.h"
#include "pdc_server_metadata.h"
#include "pdc_server_data.h"
#include "pdc_timing.h"
#include "pdc_server_region_cache.h"
#include "pdc_server_region_transfer_metadata_query.h"
#include "pdc_logger.h"
#include "pdc_malloc.h"
#include "pdc_tf_server.h"
#include "pdc_tf_profiler.h"
#include "pdc_an_server.h"
#include "pdc_mercury_auth.h"

#ifdef PDC_HAS_CRAY_DRC
#include <rdmacred.h>
#endif

#ifdef ENABLE_ROCKSDB
#include "rocksdb/c.h"
rocksdb_t *rocksdb_g;
#endif

#ifdef ENABLE_SQLITE3
#include "sqlite3.h"
sqlite3 *sqlite3_db_g;
#endif

#include "bulki.h"
#include "bulki_serde.h"
#include "pdc_checkpoint_format.h"

// Check how long PDC has run every OP_INTERVAL operations
#define PDC_CHECKPOINT_CHK_OP_INTERVAL 2000
// Checkpoint every INTERVAL_SEC second and at least OP_INTERVAL operations
#define PDC_CHECKPOINT_MIN_INTERVAL_SEC 1800

// Bounds for untrusted checkpoint data
#define PDC_CHECKPOINT_MAX_METADATA_COUNT 10000000
#define PDC_CHECKPOINT_MAX_KVTAG_KEY_LEN  65536
#define PDC_CHECKPOINT_MAX_KVTAG_SIZE     (1u << 24)
#define PDC_CHECKPOINT_MAX_REGION_COUNT   1000000
#define PDC_CHECKPOINT_MAX_HIST_NBIN      65536

// Global debug variable to control debug printfs
int is_debug_g       = 0;
int pdc_client_num_g = 0;

hg_class_t *  hg_class_g   = NULL;
hg_context_t *hg_context_g = NULL;

// Below three are guarded by pdc_server_task_mutex_g for multi-thread
pdc_task_list_t *pdc_server_agg_task_head_g = NULL;
pdc_task_list_t *pdc_server_s2s_task_head_g = NULL;
int              pdc_server_task_id_g       = PDC_SERVER_TASK_INIT_VALUE;

pdc_client_info_t *       pdc_client_info_g        = NULL;
pdc_remote_server_info_t *pdc_remote_server_info_g = NULL;
char *                    all_addr_strings_1d_g    = NULL;
char **                   all_addr_strings_g       = NULL;
int                       is_hash_table_init_g     = 0;
int                       lustre_stripe_size_mb_g  = 16;
int                       lustre_total_ost_g       = 0;
int                       pdc_disable_checkpoint_g = 0;

hg_id_t get_remote_metadata_register_id_g;
hg_id_t buf_map_server_register_id_g;
hg_id_t buf_unmap_server_register_id_g;
hg_id_t server_lookup_client_register_id_g;
hg_id_t server_lookup_remote_server_register_id_g;
hg_id_t notify_io_complete_register_id_g;
hg_id_t update_region_loc_register_id_g;
hg_id_t notify_region_update_register_id_g;
hg_id_t get_metadata_by_id_register_id_g;
hg_id_t bulk_rpc_register_id_g;
hg_id_t storage_meta_name_query_register_id_g;
hg_id_t get_storage_meta_name_query_bulk_result_rpc_register_id_g;
hg_id_t notify_client_multi_io_complete_rpc_register_id_g;
hg_id_t server_checkpoint_rpc_register_id_g;
hg_id_t send_shm_register_id_g;
hg_id_t send_client_storage_meta_rpc_register_id_g;
hg_id_t send_read_sel_obj_id_rpc_register_id_g;
hg_id_t send_nhits_register_id_g;
hg_id_t send_bulk_rpc_register_id_g;

// Global thread pool
extern hg_thread_pool_t *hg_test_thread_pool_g;
extern hg_thread_pool_t *hg_test_thread_pool_fs_g;

hg_atomic_int32_t close_server_g;
char              pdc_server_tmp_dir_g[TMP_DIR_STRING_LEN];
int               is_restart_g                 = 0;
int               pdc_server_rank_g            = 0;
int               pdc_server_size_g            = 1;
int               write_to_bb_percentage_g     = 0;
int               pdc_nost_per_file_g          = 0;
int               nclient_per_node             = 0;
int               n_get_remote_storage_meta_g  = 0;
int               update_remote_region_count_g = 0;
int               update_local_region_count_g  = 0;
int               n_fwrite_g                   = 0;
int               n_fread_g                    = 0;
int               n_fopen_g                    = 0;
double            fread_total_MB               = 0;
double            fwrite_total_MB              = 0;
int               n_read_from_bb_g             = 0;
int               read_from_bb_size_g          = 0;
int               gen_hist_g                   = 0;
int               gen_fastbit_idx_g            = 0;
int               use_fastbit_idx_g            = 0;
int               use_rocksdb_g                = 0;
int               use_sqlite3_g                = 0;
char *            gBinningOption               = NULL;

double server_write_time_g                  = 0.0;
double server_read_time_g                   = 0.0;
double server_get_storage_info_time_g       = 0.0;
double server_fopen_time_g                  = 0.0;
double server_fsync_time_g                  = 0.0;
double server_total_io_time_g               = 0.0;
double server_update_region_location_time_g = 0.0;
double server_io_elapsed_time_g             = 0.0;

// Debug var
volatile int dbg_sleep_g = 1;

// Stat var
double total_mem_usage_g = 0.0;

// Data server related
pdc_data_server_io_list_t *  pdc_data_server_read_list_head_g    = NULL;
pdc_data_server_io_list_t *  pdc_data_server_write_list_head_g   = NULL;
update_storage_meta_list_t * pdc_update_storage_meta_list_head_g = NULL;
extern data_server_region_t *dataserver_region_g;

static pbool_t
PDC_is_perlmutter_system(void)
{
    const char *nersc_host = getenv("NERSC_HOST");

    return (nersc_host != NULL && strcmp(nersc_host, "perlmutter") == 0);
}

static const char *
PDC_get_default_mercury_transport(void)
{
    return (PDC_is_perlmutter_system() == TRUE) ? "ofi+cxi" : "ofi+tcp";
}

/*
 * Init the remote server info structure
 *
 * \param  info [IN]        PDC remote server info
 *
 * \return Non-negative on success/Negative on failure
 */
perr_t
PDC_Server_remote_server_info_init(pdc_remote_server_info_t *info)
{
    FUNC_ENTER(NULL);
    perr_t ret_value = SUCCEED;

    if (info == NULL)
        PGOTO_ERROR(FAIL, "info was NULL, unable to init pdc_remote_server_info_t");

    info->addr_string = NULL;
    info->addr_valid  = 0;
    info->addr        = 0;

done:
    FUNC_LEAVE(ret_value);
}

/*
 * Destroy the client info structures, free the allocated space
 *
 * \param  info[IN]        Pointer to the client info structures
 *
 * \return Non-negative on success/Negative on failure
 */
static perr_t
PDC_Server_destroy_client_info(pdc_client_info_t *info)
{
    FUNC_ENTER(NULL);

    int         i;
    perr_t      ret_value = SUCCEED;
    hg_return_t hg_ret;

    // Destroy addr and handle
    for (i = 0; i < pdc_client_num_g; i++) {

        if (info[i].addr_valid == 1) {
            hg_ret = HG_Addr_free(hg_class_g, info[i].addr);
            if (hg_ret != HG_SUCCESS)
                PGOTO_ERROR(FAIL, "Error with HG_Addr_free");
            info[i].addr_valid = 0;
        }
    } // end of for

    info = (pdc_client_info_t *)PDC_free(info);
done:
    FUNC_LEAVE(ret_value);
}

/*
 * Init the client info structure
 *
 * \param  a[IN]        PDC client info structure pointer
 *
 * \return Non-negative on success/Negative on failure
 */
perr_t
PDC_client_info_init(pdc_client_info_t *pdc_client_info)
{
    FUNC_ENTER(NULL);

    perr_t ret_value = SUCCEED;

    if (pdc_client_info == NULL)
        PGOTO_ERROR(FAIL, "pdc_client_info was NULL");

    memset(pdc_client_info->addr_string, 0, ADDR_MAX);
    pdc_client_info->addr_valid = 0;

done:
    FUNC_LEAVE(ret_value);
}

/*
 * Callback function, allocates the client info structure with the first connectiong from all clients,
 * copies the client's address, and when received all clients' test connection message, start the lookup
 * process to test connection to all clients.
 *
 * \param  callback_info[IN]        Mercury callback info pointer
 *
 * \return Non-negative on success/Negative on failure
 */
hg_return_t
PDC_Server_get_client_addr(const struct hg_cb_info *callback_info)
{
    FUNC_ENTER(NULL);

    int         i;
    hg_return_t ret_value = HG_SUCCESS;

    client_test_connect_args *in = (client_test_connect_args *)callback_info->arg;
#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_lock(&pdc_client_addr_mutex_g);
#endif

    if (pdc_client_info_g && in->is_init == 1) {
        if (is_debug_g && pdc_server_rank_g == 0)
            LOG_INFO("New application run detected, create new client info\n");

        PDC_Server_destroy_client_info(pdc_client_info_g);
        pdc_client_info_g = NULL;
    }

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_lock(&pdc_client_info_mutex_g);
#endif
    if (pdc_client_info_g == NULL) {
        if (in->nclient <= 0 || in->nclient > 65536)
            PGOTO_ERROR(FAIL, "Invalid nclient value %d", in->nclient);
        pdc_client_num_g  = in->nclient;
        pdc_client_info_g = (pdc_client_info_t *)PDC_calloc(sizeof(pdc_client_info_t), in->nclient);
        if (pdc_client_info_g == NULL)
            PGOTO_ERROR(FAIL, "PDC_Calloc failed");

        for (i = 0; i < in->nclient; i++)
            PDC_client_info_init(&pdc_client_info_g[i]);
    }

    // Copy the client's address
    memcpy(pdc_client_info_g[in->client_id].addr_string, in->client_addr, sizeof(char) * ADDR_MAX);

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_unlock(&pdc_client_info_mutex_g);
#endif

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_unlock(&pdc_client_addr_mutex_g);
#endif

done:
    FUNC_LEAVE(ret_value);
}

/*
 * Print the Mercury version
 *
 * \return void
 */
void
PDC_Server_print_version()
{
    FUNC_ENTER(NULL);

    unsigned major, minor, patch;

    HG_Version_get(&major, &minor, &patch);
    LOG_INFO("Server running mercury version %u.%u-%u\n", major, minor, patch);

    FUNC_LEAVE_VOID();
}

/*
 * Write the servers' addresses to file, so that client can read the file and
 * get all the servers' addresses.
 *
 * \param  addr_strings[IN]     2D char array of all servers' network address
 *
 * \return Non-negative on success/Negative on failure
 */
perr_t
PDC_Server_write_addr_to_file(char **addr_strings, int n)
{
    FUNC_ENTER(NULL);

    perr_t ret_value = SUCCEED;
    char   config_fname[ADDR_MAX];
    char   tmp_fname[ADDR_MAX + 4];
    int    i;

    // write to a temporary file and rename it, so clients never see a partial config file
    if (strpbrk(pdc_server_tmp_dir_g, ";&|`$<>") != NULL)
        PGOTO_ERROR(FAIL, "Invalid characters in server tmp dir path");
    snprintf(config_fname, ADDR_MAX, "%s%s", pdc_server_tmp_dir_g, pdc_server_cfg_name_g);
    snprintf(tmp_fname, sizeof(tmp_fname), "%s.tmp", config_fname);
    int _na_fd = open(tmp_fname, O_WRONLY | O_CREAT | O_TRUNC, 0600);
    if (_na_fd < 0)
        PGOTO_ERROR(FAIL, "Could not open config file from: %s", tmp_fname);
    FILE *na_config = fdopen(_na_fd, "w");
    if (na_config == NULL) {
        close(_na_fd);
        PGOTO_ERROR(FAIL, "Could not fdopen config file from: %s", tmp_fname);
    }

    fprintf(na_config, "%d\n", n);
    for (i = 0; i < n; i++) {
        fprintf(na_config, "%s\n", addr_strings[i]);
    }
    int write_failed = ferror(na_config);
    if (fclose(na_config) != 0 || write_failed)
        PGOTO_ERROR(FAIL, "Could not write config file: %s", tmp_fname);
    na_config = NULL;

    if (rename(tmp_fname, config_fname) != 0)
        PGOTO_ERROR(FAIL, "Could not rename %s to %s", tmp_fname, config_fname);

done:
    FUNC_LEAVE(ret_value);
}

static perr_t
remove_directory(const char *dir)
{
    FUNC_ENTER(NULL);

    int     ret_value = 0;
    FTS *   ftsp      = NULL;
    FTSENT *curr;

    // Cast needed (in C) because fts_open() takes a "char * const *", instead
    // of a "const char * const *", which is only allowed in C++. fts_open()
    // does not modify the argument.
    char *files[] = {(char *)dir, NULL};

    // FTS_NOCHDIR  - Avoid changing cwd, which could cause unexpected behavior
    //                in multithreaded programs
    // FTS_PHYSICAL - Don't follow symlinks. Prevents deletion of files outside
    //                of the specified directory
    // FTS_XDEV     - Don't cross filesystem boundaries
    ftsp = fts_open(files, FTS_NOCHDIR | FTS_PHYSICAL | FTS_XDEV, NULL);
    if (!ftsp)
        PGOTO_ERROR(FAIL, "Error with fts_open [%s], errno: [%s]", dir, strerror(curr->fts_errno));

    while ((curr = fts_read(ftsp))) {
        switch (curr->fts_info) {
            case FTS_NS:
            case FTS_DNR:
            case FTS_ERR:
                break;
            case FTS_DC:
            case FTS_DOT:
            case FTS_NSOK:
                // Not reached unless FTS_LOGICAL, FTS_SEEDOT, or FTS_NOSTAT were
                // passed to fts_open()
                break;
            case FTS_D:
                // Do nothing. Need depth-first search, so directories are deleted
                // in FTS_DP
                break;
            case FTS_DP:
            case FTS_F:
            case FTS_SL:
            case FTS_SLNONE:
            case FTS_DEFAULT:
                if (remove(curr->fts_accpath) < 0) {
                    PGOTO_ERROR(FAIL, "Error with remove: %s: errno: %s\n", curr->fts_path,
                                strerror(curr->fts_errno));
                }
                break;
        }
    }

done:
    if (ftsp)
        fts_close(ftsp);

    FUNC_LEAVE(ret_value);
}

/*
 * Remove server config file
 *
 * \return Non-negative on success/Negative on failure
 */
perr_t
PDC_Server_rm_config_file()
{
    FUNC_ENTER(NULL);

    perr_t ret_value = SUCCEED;
    char   config_fname[ADDR_MAX];

    snprintf(config_fname, ADDR_MAX, "%s%s", pdc_server_tmp_dir_g, pdc_server_cfg_name_g);

    if (remove(config_fname) != 0)
        PGOTO_ERROR(FAIL, "Unable to delete the config file[%s]", config_fname);

#ifdef ENABLE_ROCKSDB
    if (use_rocksdb_g) {
        snprintf(config_fname, ADDR_MAX, "/tmp/PDC_rocksdb_%d", pdc_server_rank_g);
        remove_directory(config_fname);
    }
#endif

#ifdef ENABLE_SQLITE3
    if (use_sqlite3_g) {
        snprintf(config_fname, ADDR_MAX, "/tmp/PDC_sqlite3_%d", pdc_server_rank_g);
        remove_directory(config_fname);
    }
#endif

done:
    FUNC_LEAVE(ret_value);
}

/*
 * Callback function of the server to lookup other servers via Mercury RPC
 *
 * \param  callback_info[IN]        Mercury callback info pointer
 *
 * \return Non-negative on success/Negative on failure
 */
static hg_return_t
lookup_remote_server_cb(const struct hg_cb_info *callback_info)
{
    FUNC_ENTER(NULL);

    hg_return_t           ret_value = HG_SUCCESS;
    uint32_t              server_id;
    server_lookup_args_t *lookup_args;

    lookup_args = (server_lookup_args_t *)callback_info->arg;
    server_id   = lookup_args->server_id;

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_lock(&update_remote_server_addr_mutex_g);
#endif
    pdc_remote_server_info_g[server_id].addr       = callback_info->info.lookup.addr;
    pdc_remote_server_info_g[server_id].addr_valid = 1;
#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_unlock(&update_remote_server_addr_mutex_g);
#endif

    if (pdc_remote_server_info_g[server_id].addr == NULL)
        PGOTO_ERROR(FAIL, "Remote server addr is NULL");

    lookup_args->ret_int = 1;

done:
    lookup_args = (server_lookup_args_t *)PDC_free(lookup_args);
    FUNC_LEAVE(ret_value);
}

/*
 * Test connection to another server, and stores the remote server's addr into
 * pdc_remote_server_info_g
 *
 * \return Non-negative on success/Negative on failure
 */
perr_t
PDC_Server_lookup_server_id(int remote_server_id)
{
    FUNC_ENTER(NULL);

    perr_t                ret_value = SUCCEED;
    hg_return_t           hg_ret    = HG_SUCCESS;
    server_lookup_args_t *lookup_args;
    unsigned              actual_count;

    if (remote_server_id == pdc_server_rank_g || pdc_remote_server_info_g[remote_server_id].addr_valid == 1)
        return SUCCEED;

    lookup_args = (server_lookup_args_t *)PDC_calloc(1, sizeof(server_lookup_args_t));

    lookup_args->server_id = remote_server_id;
    hg_ret                 = HG_Addr_lookup(hg_context_g, lookup_remote_server_cb, lookup_args,
                            pdc_remote_server_info_g[remote_server_id].addr_string, HG_OP_ID_IGNORE);
    if (hg_ret != HG_SUCCESS)
        PGOTO_ERROR(FAIL, "Connection to remote server FAILED");

    hg_ret = HG_Trigger(hg_context_g, 0 /* timeout */, 1 /* max count */, &actual_count);

done:
    FUNC_LEAVE(ret_value);
}

/*
 * Test connection to all other servers
 *
 * \return Non-negative on success/Negative on failure
 */
perr_t
PDC_Server_lookup_all_servers()
{
    FUNC_ENTER(NULL);

    int    i, j;
    perr_t ret_value = SUCCEED;

    // Lookup and fill the remote server info
    for (j = 0; j < pdc_server_size_g; j++) {

#ifdef ENABLE_MPI
        MPI_Barrier(MPI_COMM_WORLD);
#endif

        if (j == pdc_server_rank_g) {
            // It's my turn, I will connect to all other servers
            for (i = 0; i < pdc_server_size_g; i++) {
                if (i == pdc_server_rank_g)
                    continue;

                if (PDC_Server_lookup_server_id(i) != SUCCEED) {
                    PGOTO_ERROR(FAIL, "Error when lookup remote server %d", i);
                }
            }
        }
    }

    if (pdc_server_rank_g == 0)
        LOG_INFO("Successfully established connection to %d other PDC servers\n", pdc_server_size_g - 1);

done:
    FUNC_LEAVE(ret_value);
}

/*
 * Callback function for HG_Addr_lookup(), creates a Mercury handle then forward the RPC message
 * to the client
 *
 * \param  callback_info[IN]        Mercury callback info pointer
 *
 * \return Non-negative on success/Negative on failure
 */
static hg_return_t
PDC_Server_lookup_client_cb(const struct hg_cb_info *callback_info)
{
    FUNC_ENTER(NULL);

    hg_return_t           ret_value = HG_SUCCESS;
    uint32_t              client_id;
    server_lookup_args_t *server_lookup_args;

    server_lookup_args = (server_lookup_args_t *)callback_info->arg;
    client_id          = server_lookup_args->client_id;

    if (client_id >= (uint32_t)pdc_client_num_g)
        PGOTO_ERROR(HG_OTHER_ERROR, "Invalid input client id %d", client_id);

    pdc_client_info_g[client_id].addr       = callback_info->info.lookup.addr;
    pdc_client_info_g[client_id].addr_valid = 1;

done:
    FUNC_LEAVE(ret_value);
}

/*
 * Lookup the available clients to obtain proper address of them for future communication
 * via Mercury.
 *
 * \param  client_id[IN]        Client's MPI rank
 *
 * \return Non-negative on success/Negative on failure
 */
perr_t
PDC_Server_lookup_client(uint32_t client_id)
{
    FUNC_ENTER(NULL);

    perr_t      ret_value = SUCCEED;
    hg_return_t hg_ret;
    unsigned    actual_count;

    if (pdc_client_num_g <= 0)
        PGOTO_ERROR(FAIL, "Number of client <= 0");
    if (pdc_client_info_g[client_id].addr_valid == 1)
        PGOTO_DONE(SUCCEED);

    // Lookup and fill the client info
    server_lookup_args_t lookup_args;
    char *               target_addr_string;

    lookup_args.server_id   = pdc_server_rank_g;
    lookup_args.client_id   = client_id;
    lookup_args.server_addr = pdc_client_info_g[client_id].addr_string;
    target_addr_string      = pdc_client_info_g[client_id].addr_string;

    hg_ret = HG_Addr_lookup(hg_context_g, PDC_Server_lookup_client_cb, &lookup_args, target_addr_string,
                            HG_OP_ID_IGNORE);
    if (hg_ret != HG_SUCCESS)
        PGOTO_ERROR(FAIL, "Connection to client %d failed", client_id);

    hg_ret = HG_Trigger(hg_context_g, 0 /* timeout */, 1 /* max count */, &actual_count);

done:
    FUNC_LEAVE(ret_value);
}

static hg_return_t
PDC_hg_handle_create_cb(hg_handle_t handle, void *arg)
{
    FUNC_ENTER(NULL);

    struct hg_thread_work *hg_thread_work = PDC_malloc(sizeof(struct hg_thread_work));
    hg_return_t            ret_value      = HG_SUCCESS;

    if (hg_thread_work == NULL)
        PGOTO_ERROR(HG_NOMEM_ERROR, "Failed to PDC_malloc hg_thread_work");

    (void)arg;
    HG_Set_data(handle, hg_thread_work, free);

done:
    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_set_close(void)
{
    FUNC_ENTER(NULL);

    perr_t             ret_value = SUCCEED;
    close_server_out_t close_out;
#ifdef PDC_TIMING
    double start;
#endif

    while (hg_atomic_get32(&close_server_g) == 0) {
        // Exit from the loop, start finalize process
#ifdef PDC_SERVER_CACHE
        PDC_region_server_cache_finalize();
#endif

#ifdef PDC_ENABLE_CHECKPOINT
#ifdef PDC_TIMING
        start = MPI_Wtime();
#endif
        if (pdc_disable_checkpoint_g == 0)
            PDC_Server_checkpoint();

#ifdef PDC_TIMING
        pdc_server_timings->PDCserver_checkpoint += MPI_Wtime() - start;
#endif
#endif
        /* Collective (MPI_Gather inside) -- every rank must reach this,
         * which they do, since every rank runs its own close_server RPC
         * handler and lands in this same loop iteration together. */
        PDC_stats_print_csv(pdc_server_rank_g, pdc_server_size_g);

        /* Barrier is needed here to make sure all servers have checkpointed data. */
        close_out.ret = 88;
        HG_Respond(close_all_server_handle_g, NULL, NULL, &close_out);
        HG_Destroy(close_all_server_handle_g);
#ifdef ENABLE_MPI
        MPI_Barrier(MPI_COMM_WORLD);
#endif
        hg_atomic_set32(&close_server_g, 1);
    }

    FUNC_LEAVE(ret_value);
}

#ifdef PDC_HAS_CRAY_DRC
/* Convert value to string */
#define DRC_ERROR_STRING_MACRO(def, value, string)                                                           \
    if (value == def)                                                                                        \
    string = #def

static const char *
drc_strerror(int errnum)
{
    FUNC_ENTER(NULL);

    const char *errstring = "UNDEFINED";

    DRC_ERROR_STRING_MACRO(DRC_SUCCESS, errnum, errstring);
    DRC_ERROR_STRING_MACRO(DRC_EINVAL, errnum, errstring);
    DRC_ERROR_STRING_MACRO(DRC_EPERM, errnum, errstring);
    DRC_ERROR_STRING_MACRO(DRC_ENOSPC, errnum, errstring);
    DRC_ERROR_STRING_MACRO(DRC_ECONNREFUSED, errnum, errstring);
    DRC_ERROR_STRING_MACRO(DRC_ALREADY_GRANTED, errnum, errstring);
    DRC_ERROR_STRING_MACRO(DRC_CRED_NOT_FOUND, errnum, errstring);
    DRC_ERROR_STRING_MACRO(DRC_CRED_CREATE_FAILURE, errnum, errstring);
    DRC_ERROR_STRING_MACRO(DRC_CRED_EXTERNAL_FAILURE, errnum, errstring);
    DRC_ERROR_STRING_MACRO(DRC_BAD_TOKEN, errnum, errstring);

    FUNC_LEAVE(errstring);
}
#endif

/*
 * Callback function of the server to lookup other servers via Mercury RPC
 *
 * \param  port[IN]        Port number for Mercury to use
 * \param  hg_class[IN]    Pointer to Mercury class
 * \param  hg_context[IN]  Pointer to Mercury context
 *
 * \return Non-negative on success/Negative on failure
 */
perr_t
PDC_Server_init(int port, hg_class_t **hg_class, hg_context_t **hg_context)
{
    FUNC_ENTER(NULL);

    perr_t              ret_value = SUCCEED;
    int                 i         = 0;
    char                self_addr_string[ADDR_MAX];
    char                na_info_string[NA_STRING_INFO_LEN];
    char *              hostname      = NULL;
    pbool_t             free_hostname = false;
    struct hg_init_info init_info     = {0};

    /* Set the default mercury transport
     * but enable overriding that to any of:
     *   "ofi+gni"
     *   "ofi+tcp"
     *   "cci+tcp"
     */
    const char *default_hg_transport = PDC_get_default_mercury_transport();
    char *      hg_transport;
#ifdef PDC_HAS_CRAY_DRC
    uint32_t          credential = 0, cookie;
    drc_info_handle_t credential_info;
    char              pdc_auth_key[256] = {'\0'};
    char *            auth_key;
    int               rc;
#endif

    // set server id start
    pdc_id_seq_g = pdc_id_seq_g * (pdc_server_rank_g + 1);

    // Create server tmp dir
    PDC_mkdir(pdc_server_tmp_dir_g);

    if (pdc_server_size_g <= 0 || pdc_server_size_g > 65536) {
        LOG_ERROR("Invalid pdc_server_size_g %d\n", pdc_server_size_g);
        FUNC_LEAVE(FAIL);
    }
    all_addr_strings_1d_g = (char *)PDC_calloc(sizeof(char), pdc_server_size_g * ADDR_MAX);
    all_addr_strings_g    = (char **)PDC_calloc(sizeof(char *), pdc_server_size_g);
    total_mem_usage_g += (sizeof(char) + sizeof(char *));

    if ((hg_transport = getenv("HG_TRANSPORT")) == NULL) {
        hg_transport = (char *)default_hg_transport;
        if (pdc_server_rank_g == 0)
            LOG_INFO("Environment variable HG_TRANSPORT was NOT set, default to %s\n", hg_transport);
    }
    else {
        LOG_INFO("Environment variable HG_TRANSPORT was set\n");
        if (strpbrk(hg_transport, ";&|`$<>") != NULL)
            hg_transport = default_hg_transport;
    }
    if ((hostname = getenv("HG_HOST")) == NULL) {
        hostname = PDC_malloc(HOSTNAME_LEN);
        memset(hostname, 0, HOSTNAME_LEN);
        gethostname(hostname, HOSTNAME_LEN - 1);
        free_hostname = true;
        if (pdc_server_rank_g == 0)
            LOG_INFO("Environment variable HG_HOST was NOT set, default to %s\n", hostname);
    }
    else
        LOG_INFO("Environment variable HG_HOST was set\n");

    snprintf(na_info_string, NA_STRING_INFO_LEN, "%s://%s:%d", hg_transport, hostname, port);

    if (pdc_server_rank_g == 0)
        LOG_INFO("Connection string: %s\n", na_info_string);

    // Clean up all the tmp files etc
    HG_Cleanup();

// gni starts here
#ifdef PDC_HAS_CRAY_DRC
    if (pdc_server_rank_g == 0) {
        credential = atoi(getenv("PDC_DRC_KEY"));
    }
    MPI_Bcast(&credential, 1, MPI_UINT32_T, 0, MPI_COMM_WORLD);

drc_access_again:
    rc = drc_access(credential, 0, &credential_info);
    if (rc != DRC_SUCCESS) { /* failed to access credential */
        if (rc == -DRC_EINVAL) {
            sleep(1);
            goto drc_access_again;
        }
        PGOTO_ERROR(FAIL, "drc_access failed (%d, %s)", rc, drc_strerror(-rc));
    }
    cookie = drc_get_first_cookie(credential_info);

    if (pdc_server_rank_g == 0) {
        LOG_INFO("# Credential is %u\n", credential);
        LOG_INFO("# Cookie is %u\n", cookie);
    }
    sprintf(pdc_auth_key, "%u", cookie);
    init_info.na_init_info.auth_key = strdup(pdc_auth_key);
#endif
    // end of gni

#ifndef ENABLE_MULTITHREAD
    init_info.na_init_info.progress_mode = NA_NO_BLOCK; // busy mode
#endif

#ifdef PDC_HAS_SHARED_SERVER
    init_info.auto_sm = HG_TRUE;
#endif
    {
        pdc_scoped_env_entry_t scoped_envs[PDC_PERLMUTTER_CXI_ENV_COUNT];
        int                    scoped_env_count = 0;
        unsigned int           scoped_svc_id    = 0;
        unsigned int           scoped_vni       = 0;
        char                   scoped_device[32];
        perr_t                 scoped_auth_ret;

        scoped_auth_ret =
            PDC_scope_perlmutter_cxi_auth_env(hg_transport, scoped_envs, &scoped_env_count, &scoped_svc_id,
                                              &scoped_vni, scoped_device, sizeof(scoped_device));
        if (scoped_auth_ret != SUCCEED && pdc_server_rank_g == 0)
            LOG_WARNING("Unable to scope Slingshot CXI auth for Mercury, falling back to provider defaults");
        else if (scoped_env_count > 0 && pdc_server_rank_g == 0)
            LOG_INFO("Scoped Slingshot CXI auth for Mercury: svc=%u vni=%u device=%s\n", scoped_svc_id,
                     scoped_vni, scoped_device);
        *hg_class = HG_Init_opt(na_info_string, HG_TRUE, &init_info);
        PDC_restore_scoped_env(scoped_envs, scoped_env_count);
    }
    if (*hg_class == NULL) {
        LOG_ERROR("Error with HG_Init()\n");
        FUNC_LEAVE(FAIL);
    }

    /* Attach handle created for worker thread */
    HG_Class_set_handle_create_callback(*hg_class, PDC_hg_handle_create_cb, NULL);

    // Create HG context
    *hg_context = HG_Context_create(*hg_class);
    if (*hg_context == NULL) {
        LOG_ERROR("Error with HG_Context_create()\n");
        FUNC_LEAVE(FAIL);
    }

    // Get server address
    PDC_get_self_addr(*hg_class, self_addr_string);

    // Init server to server communication.
    /* pdc_server_size_g already validated above */
    pdc_remote_server_info_g =
        (pdc_remote_server_info_t *)PDC_calloc(sizeof(pdc_remote_server_info_t), pdc_server_size_g);

    for (i = 0; i < pdc_server_size_g; i++) {
        ret_value = PDC_Server_remote_server_info_init(&pdc_remote_server_info_g[i]);
        if (ret_value != SUCCEED)
            PGOTO_ERROR(FAIL, "Error with PDC_Server_remote_server_info_init");
    }

    // Gather addresses
#ifdef ENABLE_MPI
    MPI_Allgather(self_addr_string, ADDR_MAX, MPI_CHAR, all_addr_strings_1d_g, ADDR_MAX, MPI_CHAR,
                  MPI_COMM_WORLD);
    for (i = 0; i < pdc_server_size_g; i++) {
        all_addr_strings_g[i]                   = &all_addr_strings_1d_g[i * ADDR_MAX];
        pdc_remote_server_info_g[i].addr_string = &all_addr_strings_1d_g[i * ADDR_MAX];
    }

#else
    strcpy(all_addr_strings_1d_g, self_addr_string);
    all_addr_strings_g[0] = all_addr_strings_1d_g;
#endif

#ifdef ENABLE_MULTITHREAD
    // Init threadpool
    char *nthread_env = getenv("PDC_SERVER_NTHREAD");
    int   n_thread    = 4;
    if (nthread_env != NULL)
        n_thread = atoi(nthread_env);

    if (n_thread < 1)
        n_thread = 2;
    hg_thread_pool_init(n_thread, &hg_test_thread_pool_g);
    hg_thread_pool_init(1, &hg_test_thread_pool_fs_g);
    if (pdc_server_rank_g == 0)
        LOG_INFO("Starting server with %d threads...\n", n_thread);
    hg_thread_mutex_init(&hash_table_new_mutex_g);
    hg_thread_mutex_init(&pdc_client_info_mutex_g);
    hg_thread_mutex_init(&pdc_metadata_hash_table_mutex_g);
    hg_thread_mutex_init(&pdc_container_hash_table_mutex_g);
    hg_thread_mutex_init(&pdc_client_addr_mutex_g);
    hg_thread_mutex_init(&pdc_time_mutex_g);
    hg_thread_mutex_init(&pdc_bloom_time_mutex_g);
    hg_thread_mutex_init(&n_metadata_mutex_g);
    hg_thread_mutex_init(&gen_obj_id_mutex_g);
    hg_thread_mutex_init(&total_mem_usage_mutex_g);
    hg_thread_mutex_init(&data_read_list_mutex_g);
    hg_thread_mutex_init(&data_write_list_mutex_g);
    hg_thread_mutex_init(&pdc_server_task_mutex_g);
    hg_thread_mutex_init(&region_struct_mutex_g);
    hg_thread_mutex_init(&data_buf_map_mutex_g);
    hg_thread_mutex_init(&data_buf_unmap_mutex_g);
    hg_thread_mutex_init(&meta_buf_map_mutex_g);
    hg_thread_mutex_init(&data_obj_map_mutex_g);
    hg_thread_mutex_init(&meta_obj_map_mutex_g);
    hg_thread_mutex_init(&lock_list_mutex_g);
    hg_thread_mutex_init(&insert_hash_table_mutex_g);
    hg_thread_mutex_init(&lock_request_mutex_g);
    hg_thread_mutex_init(&addr_valid_mutex_g);
    hg_thread_mutex_init(&update_remote_server_addr_mutex_g);
#else
    if (pdc_server_rank_g == 0)
        LOG_INFO("Without multi-thread\n");
#endif

#ifdef PDC_SERVER_CACHE
    if (pdc_server_rank_g == 0)
        LOG_INFO("Read cache enabled\n");
#endif

#ifdef PDC_ENABLE_IDIOMS
    // Initialize IDIOMS
    if (pdc_server_rank_g == 0)
        LOG_INFO("IDIOMS index enabled\n");
    PDC_Server_metadata_index_init(pdc_server_size_g, pdc_server_rank_g);
#endif

    // Must precede PDC_Server_restart: the graphs it reloads link to these functions by name
    if (PDCtf_init_builtin_funcs() != SUCCEED)
        PGOTO_ERROR(FAIL, "Error with PDCtf_init_builtin_funcs");
    if (PDCan_init_builtin_funcs() != SUCCEED)
        PGOTO_ERROR(FAIL, "Error with PDCan_init_builtin_funcs");

    // TODO: support restart with different number of servers than previous run
    char checkpoint_file[ADDR_MAX + sizeof(int) + 1];
    if (is_restart_g == 1) {
        if (strpbrk(pdc_server_tmp_dir_g, ";&|`$<>") != NULL)
            PGOTO_ERROR(FAIL, "Invalid characters in server tmp dir path");
        snprintf(checkpoint_file, ADDR_MAX, "%s/%d/metadata_checkpoint.%d", pdc_server_tmp_dir_g,
                 pdc_server_rank_g, pdc_server_rank_g);

        ret_value = PDC_Server_restart(checkpoint_file);
        if (ret_value != SUCCEED)
            PGOTO_ERROR(FAIL, "Error with PDC_Server_restart");
#ifdef PDC_ENABLE_IDIOMS
        metadata_index_recover(pdc_server_tmp_dir_g, pdc_server_size_g, pdc_server_rank_g);
#endif
    }
    else {
        // We are starting a brand new server
        transfer_request_metadata_query_init_bulki(pdc_server_size_g, NULL);
        if (is_hash_table_init_g != 1) {
            ret_value = PDC_Server_init_hash_table();
            if (ret_value != SUCCEED)
                PGOTO_ERROR(FAIL, "Error with PDC_Server_init_hash_table");
        }
    }

    // Data server related init
    pdc_data_server_read_list_head_g    = NULL;
    pdc_data_server_write_list_head_g   = NULL;
    pdc_update_storage_meta_list_head_g = NULL;
    pdc_buffered_bulk_update_total_g    = 0;
    pdc_nbuffered_bulk_update_g         = 0;

    // Initalize atomic variable to finalize server
    hg_atomic_set32(&close_server_g, 0);

    n_metadata_g = 0;

    // PDC transfer_request infrastructures
    PDC_server_transfer_request_init();
#ifdef PDC_SERVER_CACHE
    PDC_region_server_cache_init();
#endif

done:
    FUNC_LEAVE(ret_value);
}

/*
 * Destroy the remote server info structures, free the allocated space
 *
 * \param  info[IN]        Pointer to the remote server info structures
 *
 * \return Non-negative on success/Negative on failure
 */
perr_t
PDC_Server_destroy_remote_server_info()
{
    FUNC_ENTER(NULL);

    int         i;
    hg_return_t hg_ret;
    perr_t      ret_value = SUCCEED;

    // Destroy addr and handle
    for (i = 0; i < pdc_server_size_g; i++) {
        if (pdc_remote_server_info_g == NULL)
            PGOTO_ERROR(FAIL, "pdc_remote_server_info_g was NULL");
        if (pdc_remote_server_info_g[i].addr_valid == 1) {
            hg_ret = HG_Addr_free(hg_class_g, pdc_remote_server_info_g[i].addr);
            if (hg_ret != HG_SUCCESS)
                PGOTO_ERROR(FAIL, "Error when calling HG_Addr_free err_code: %d", hg_ret);
            pdc_remote_server_info_g[i].addr_valid = 0;
        }
    }

done:
    FUNC_LEAVE(ret_value);
}

/*
 * Finalize the server, free allocated spaces
 *
 * \return Non-negative on success/Negative on failure
 */
perr_t
PDC_Server_finalize()
{
    FUNC_ENTER(NULL);

    pdc_data_server_io_list_t *io_elt     = NULL;
    region_list_t *            region_elt = NULL, *region_tmp = NULL;
    perr_t                     ret_value = SUCCEED;
    hg_return_t                hg_ret;

    transfer_request_metadata_query_finalize();

    // Debug: check duplicates
    if (is_debug_g == 1)
        PDC_Server_metadata_duplicate_check();

    // Remove the opened shm
    DL_FOREACH(pdc_data_server_read_list_head_g, io_elt)
    {
        // remove IO request and its shm of perviously used obj
        DL_FOREACH_SAFE(io_elt->region_list_head, region_elt, region_tmp)
        {
            if (region_elt->shm_fd > 0)
                ret_value = PDC_Server_close_shm(region_elt, 1);
            DL_DELETE(io_elt->region_list_head, region_elt);
            region_elt = (region_list_t *)PDC_free(region_elt);
        }
        io_elt->region_list_head = NULL;
    }
    // Free hash table
    if (metadata_hash_table_g != NULL)
        hash_table_free(metadata_hash_table_g);

    ret_value = PDC_Server_destroy_client_info(pdc_client_info_g);
    if (ret_value != SUCCEED)
        PGOTO_ERROR(FAIL, "Error with PDC_Server_destroy_client_info");

    ret_value = PDC_Server_destroy_remote_server_info();
    if (ret_value != SUCCEED)
        PGOTO_ERROR(FAIL, "Error with PDC_Server_destroy_client_info");

    PDC_Close_cache_file();

#ifdef ENABLE_TIMING

    double all_bloom_check_time_max, all_bloom_check_time_min, all_insert_time_max, all_insert_time_min;
    double all_server_bloom_init_time_min, all_server_bloom_init_time_max;
    double all_server_hash_insert_time_min, all_server_hash_insert_time_max;

#ifdef ENABLE_MPI
    MPI_Reduce(&server_bloom_check_time_g, &all_bloom_check_time_max, 1, MPI_DOUBLE, MPI_MAX, 0,
               MPI_COMM_WORLD);
    MPI_Reduce(&server_bloom_check_time_g, &all_bloom_check_time_min, 1, MPI_DOUBLE, MPI_MIN, 0,
               MPI_COMM_WORLD);
    MPI_Reduce(&server_insert_time_g, &all_insert_time_max, 1, MPI_DOUBLE, MPI_MAX, 0, MPI_COMM_WORLD);
    MPI_Reduce(&server_insert_time_g, &all_insert_time_min, 1, MPI_DOUBLE, MPI_MIN, 0, MPI_COMM_WORLD);

    MPI_Reduce(&server_bloom_init_time_g, &all_server_bloom_init_time_max, 1, MPI_DOUBLE, MPI_MIN, 0,
               MPI_COMM_WORLD);
    MPI_Reduce(&server_bloom_init_time_g, &all_server_bloom_init_time_min, 1, MPI_DOUBLE, MPI_MIN, 0,
               MPI_COMM_WORLD);
    MPI_Reduce(&server_hash_insert_time_g, &all_server_hash_insert_time_max, 1, MPI_DOUBLE, MPI_MAX, 0,
               MPI_COMM_WORLD);
    MPI_Reduce(&server_hash_insert_time_g, &all_server_hash_insert_time_min, 1, MPI_DOUBLE, MPI_MIN, 0,
               MPI_COMM_WORLD);
#else
    all_bloom_check_time_min        = server_bloom_check_time_g;
    all_bloom_check_time_max        = server_bloom_check_time_g;
    all_insert_time_max             = server_insert_time_g;
    all_insert_time_min             = server_insert_time_g;
    all_server_bloom_init_time_min  = server_bloom_init_time_g;
    all_server_bloom_init_time_max  = server_bloom_init_time_g;
    all_server_hash_insert_time_max = server_hash_insert_time_g;
    all_server_hash_insert_time_min = server_hash_insert_time_g;
#endif

#endif

#ifdef ENABLE_MULTITHREAD
    // Destory pool
    hg_thread_pool_destroy(hg_test_thread_pool_fs_g);

    hg_thread_mutex_destroy(&hash_table_new_mutex_g);
    hg_thread_mutex_destroy(&pdc_client_info_mutex_g);
    hg_thread_mutex_destroy(&pdc_time_mutex_g);
    hg_thread_mutex_destroy(&pdc_metadata_hash_table_mutex_g);
    hg_thread_mutex_destroy(&pdc_container_hash_table_mutex_g);
    hg_thread_mutex_destroy(&pdc_client_addr_mutex_g);
    hg_thread_mutex_destroy(&pdc_bloom_time_mutex_g);
    hg_thread_mutex_destroy(&n_metadata_mutex_g);
    hg_thread_mutex_destroy(&gen_obj_id_mutex_g);
    hg_thread_mutex_destroy(&total_mem_usage_mutex_g);
    hg_thread_mutex_destroy(&data_read_list_mutex_g);
    hg_thread_mutex_destroy(&data_write_list_mutex_g);
    hg_thread_mutex_destroy(&pdc_server_task_mutex_g);
    hg_thread_mutex_destroy(&region_struct_mutex_g);
    hg_thread_mutex_destroy(&data_buf_map_mutex_g);
    hg_thread_mutex_destroy(&data_buf_unmap_mutex_g);
    hg_thread_mutex_destroy(&meta_buf_map_mutex_g);
    hg_thread_mutex_destroy(&data_obj_map_mutex_g);
    hg_thread_mutex_destroy(&meta_obj_map_mutex_g);
    hg_thread_mutex_destroy(&insert_hash_table_mutex_g);
    hg_thread_mutex_destroy(&lock_list_mutex_g);
    hg_thread_mutex_destroy(&lock_request_mutex_g);
    hg_thread_mutex_destroy(&addr_valid_mutex_g);
    hg_thread_mutex_destroy(&update_remote_server_addr_mutex_g);
#endif
    PDC_Server_clear_obj_region();
    PDC_server_transfer_request_finalize();

    if (pdc_server_rank_g == 0)
        PDC_Server_rm_config_file();

    hg_ret = HG_Context_destroy(hg_context_g);
    if (hg_ret != HG_SUCCESS)
        PGOTO_ERROR(FAIL, "Error with HG_Context_destroy");

    hg_ret = HG_Finalize(hg_class_g);
    if (hg_ret != HG_SUCCESS)
        LOG_WARNING("Error with HG_Finalize\n");

done:
    all_addr_strings_g    = (char **)PDC_free(all_addr_strings_g);
    all_addr_strings_1d_g = (char *)PDC_free(all_addr_strings_1d_g);

    FUNC_LEAVE(ret_value);
}

hg_return_t
PDC_Server_recv_shm_cb(const struct hg_cb_info *callback_info)
{
    FUNC_ENTER(NULL);

    pdc_shm_info_t *shm_info;

    shm_info = (pdc_shm_info_t *)callback_info->arg;

    LOG_INFO("recv shm from %d: [%s], %" PRIu64 "\n", shm_info->client_id, shm_info->shm_addr,
             shm_info->size);

    FUNC_LEAVE(HG_SUCCESS);
}

hg_return_t
PDC_Server_checkpoint_cb()
{
    FUNC_ENTER(NULL);

    if (pdc_disable_checkpoint_g == 0)
        PDC_Server_checkpoint();

    FUNC_LEAVE(HG_SUCCESS);
}

/*
 * Checkpoint in-memory metadata to persistant storage, each server writes to one file
 *
 * \param  filename[IN]     Checkpoint file name
 *
 * \return Non-negative on success/Negative on failure
 */
perr_t
PDC_Server_checkpoint()
{
    FUNC_ENTER(NULL);

    if (pdc_server_rank_g == 0)
        LOG_WARNING("Checkpoint start\n");

    perr_t                       ret_value = SUCCEED;
    pdc_metadata_t *             elt;
    region_list_t *              region_elt;
    pdc_kvtag_list_t *           kvlist_elt;
    pdc_hash_table_entry_head *  head;
    pdc_cont_hash_table_entry_t *cont_head;
    int n_entry, metadata_size = 0, region_count = 0, n_region, n_objs, n_write_region = 0, n_kvtag, key_len;
    uint32_t          hash_key;
    HashTablePair     pair;
    char              checkpoint_file[ADDR_MAX], checkpoint_file_local[ADDR_MAX], cmd[4096];
    HashTableIterator hash_table_iter;
    char *            env_char;
    bool              use_tmpfs = false;
    FILE *            file;
    int               fd;

    // BULKI-specific variables
    BULKI *checkpoint_bulki = NULL;

    // Timing
    struct timeval pdc_timer_start;
    struct timeval pdc_timer_end;
    struct timeval pdc_timer_end_rank;
    double         checkpoint_time, checkpoint_time_rank;
    gettimeofday(&pdc_timer_start, 0);

    env_char = getenv("PDC_CHECKPOINT_TMPFS");
    if (env_char && atoi(env_char) != 0)
        use_tmpfs = true;

    {
        char _dir[4096];
        snprintf(_dir, sizeof(_dir), "%s/%d", pdc_server_tmp_dir_g, pdc_server_rank_g);
        mkdir(_dir, 0755);
    }
#ifdef ENABLE_LUSTRE
    if (strpbrk(pdc_server_tmp_dir_g, ";&|`$<>\\") == NULL) {
        snprintf(cmd, 4096, "lfs setstripe -c 1 -S 16m -i %d %s/%d", pdc_server_rank_g % lustre_total_ost_g,
                 pdc_server_tmp_dir_g, pdc_server_rank_g);
        system(cmd);
    }
#endif
    snprintf(checkpoint_file, ADDR_MAX, "%s/%d/metadata_checkpoint.%d", pdc_server_tmp_dir_g,
             pdc_server_rank_g, pdc_server_rank_g);
    snprintf(checkpoint_file_local, ADDR_MAX, "/tmp/metadata_checkpoint.%d", pdc_server_rank_g);
    if (pdc_server_rank_g == 0)
        LOG_INFO("Checkpoint file [%s]\n", checkpoint_file);

    // initialize BULKI structure - estimate initial capacity
    checkpoint_bulki = BULKI_init(5);

    // BULKI version number for validation
    BULKI_put_incremental(checkpoint_bulki, BULKI_singleton_ENTITY("version_number", PDC_STRING),
                          BULKI_ENTITY(PDC_CHECKPOINT_MAGIC_CURRENT, 1, PDC_STRING, PDC_CLS_ITEM));

    // Checkpoint this rank's next-object-id counter. PDC_Server_gen_obj_id
    // (pdc_server_metadata.c) is a bare in-memory pdc_id_seq_g++, with no
    // checkpoint/restore of its own -- without this, PDC_Server_restart
    // reinitializes it back to this rank's startup base (see "set server
    // id start" in PDC_Server_init), and the very first object any client
    // creates after the restart gets handed an ID already in use by an
    // object this same checkpoint just reloaded (e.g. a posthoc analyze
    // phase's freshly created magnitude_N colliding with the write
    // phase's vx_0), silently aliasing two unrelated objects together.
    uint64_t next_obj_id = pdc_id_seq_g;
    BULKI_put_incremental(checkpoint_bulki, BULKI_singleton_ENTITY("next_obj_id", PDC_STRING),
                          BULKI_ENTITY(&next_obj_id, 1, PDC_UINT64, PDC_CLS_ITEM));

    // checkpoint containers
    n_entry = hash_table_num_entries(container_hash_table_g);

    BULKI_Entity *containers_array = empty_BULKI_Array_Entity_with_capacity(n_entry > 0 ? n_entry : 1);

    hash_table_iterate(container_hash_table_g, &hash_table_iter);
    while (n_entry != 0 && hash_table_iter_has_more(&hash_table_iter)) {
        pair      = hash_table_iter_next(&hash_table_iter);
        cont_head = pair.value;

        BULKI *container_entry = BULKI_init(2);

        hash_key = PDC_get_hash_by_name(cont_head->cont_name);
        BULKI_put_incremental(container_entry, BULKI_singleton_ENTITY("hash_key", PDC_STRING),
                              BULKI_ENTITY(&hash_key, 1, PDC_UINT32, PDC_CLS_ITEM));

        // store the container structure as binary blob
        BULKI_put_incremental(
            container_entry, BULKI_singleton_ENTITY("cont_data", PDC_STRING),
            BULKI_ENTITY(cont_head, sizeof(pdc_cont_hash_table_entry_t), PDC_UINT8, PDC_CLS_ARRAY));

        BULKI_ENTITY_append_BULKI_incremental(containers_array, container_entry);
    }

    BULKI_put_incremental(checkpoint_bulki, BULKI_singleton_ENTITY("containers", PDC_STRING),
                          containers_array);

    // checkpoint metadata hash table
    n_entry = hash_table_num_entries(metadata_hash_table_g);

    BULKI_Entity *metadata_entries_array = empty_BULKI_Array_Entity_with_capacity(n_entry > 0 ? n_entry : 1);

    hash_table_iterate(metadata_hash_table_g, &hash_table_iter);

    while (n_entry != 0 && hash_table_iter_has_more(&hash_table_iter)) {
        pair = hash_table_iter_next(&hash_table_iter);
        head = pair.value;

        BULKI *hash_entry = BULKI_init(3);

        // Store number of objects
        BULKI_put_incremental(hash_entry, BULKI_singleton_ENTITY("n_obj", PDC_STRING),
                              BULKI_ENTITY(&head->n_obj, 1, PDC_INT, PDC_CLS_ITEM));

        hash_key = PDC_get_hash_by_name(head->metadata->obj_name);
        BULKI_put_incremental(hash_entry, BULKI_singleton_ENTITY("hash_key", PDC_STRING),
                              BULKI_ENTITY(&hash_key, 1, PDC_UINT32, PDC_CLS_ITEM));

        // array of metadata objects
        BULKI_Entity *metadata_objs_array =
            empty_BULKI_Array_Entity_with_capacity(head->n_obj > 0 ? head->n_obj : 1);

        // iterate every metadata structure in current entry
        DL_FOREACH(head->metadata, elt)
        {
            BULKI *metadata_obj = BULKI_init(3);

            // store metadata structure
            BULKI_put_incremental(metadata_obj, BULKI_singleton_ENTITY("metadata", PDC_STRING),
                                  BULKI_ENTITY(elt, sizeof(pdc_metadata_t), PDC_UINT8, PDC_CLS_ARRAY));

            // kv tags
            DL_COUNT(elt->kvtag_list_head, kvlist_elt, n_kvtag);

            BULKI_Entity *kvtags_array = empty_BULKI_Array_Entity_with_capacity(n_kvtag > 0 ? n_kvtag : 1);
            DL_FOREACH(elt->kvtag_list_head, kvlist_elt)
            {
                BULKI *kvtag_entry = BULKI_init(4);

                BULKI_put_incremental(kvtag_entry, BULKI_singleton_ENTITY("key", PDC_STRING),
                                      BULKI_singleton_ENTITY(kvlist_elt->kvtag->name, PDC_STRING));

                BULKI_put_incremental(kvtag_entry, BULKI_singleton_ENTITY("size", PDC_STRING),
                                      BULKI_ENTITY(&kvlist_elt->kvtag->size, 1, PDC_UINT32, PDC_CLS_ITEM));

                BULKI_put_incremental(kvtag_entry, BULKI_singleton_ENTITY("type", PDC_STRING),
                                      BULKI_ENTITY(&kvlist_elt->kvtag->type, 1, PDC_INT8, PDC_CLS_ITEM));

                BULKI_put_incremental(kvtag_entry, BULKI_singleton_ENTITY("value", PDC_STRING),
                                      BULKI_ENTITY(kvlist_elt->kvtag->value, kvlist_elt->kvtag->size,
                                                   PDC_UINT8, PDC_CLS_ARRAY));

                BULKI_ENTITY_append_BULKI_incremental(kvtags_array, kvtag_entry);
            }

            BULKI_put_incremental(metadata_obj, BULKI_singleton_ENTITY("kvtags", PDC_STRING), kvtags_array);

            // storage regions
            n_region = 0;
            DL_COUNT(elt->storage_region_list_head, region_elt, n_region);

            BULKI_Entity *regions_array = empty_BULKI_Array_Entity_with_capacity(n_region > 0 ? n_region : 1);
            if (n_region > 0) {
                n_write_region = 0;
                DL_FOREACH(elt->storage_region_list_head, region_elt)
                {
                    BULKI *region_entry = BULKI_init(3);

                    // store region structure
                    BULKI_put_incremental(
                        region_entry, BULKI_singleton_ENTITY("region", PDC_STRING),
                        BULKI_ENTITY(region_elt, sizeof(region_list_t), PDC_UINT8, PDC_CLS_ARRAY));

                    // store histogram if present
                    int has_hist = 0;
                    if (region_elt->region_hist != NULL)
                        has_hist = 1;

                    BULKI_put_incremental(region_entry, BULKI_singleton_ENTITY("has_hist", PDC_STRING),
                                          BULKI_ENTITY(&has_hist, 1, PDC_INT, PDC_CLS_ITEM));

                    if (has_hist == 1) {
                        BULKI *histogram = BULKI_init(5);

                        BULKI_put_incremental(
                            histogram, BULKI_singleton_ENTITY("dtype", PDC_STRING),
                            BULKI_ENTITY(&region_elt->region_hist->dtype, 1, PDC_INT, PDC_CLS_ITEM));

                        BULKI_put_incremental(
                            histogram, BULKI_singleton_ENTITY("nbin", PDC_STRING),
                            BULKI_ENTITY(&region_elt->region_hist->nbin, 1, PDC_INT, PDC_CLS_ITEM));

                        BULKI_put_incremental(histogram, BULKI_singleton_ENTITY("range", PDC_STRING),
                                              BULKI_ENTITY(region_elt->region_hist->range,
                                                           region_elt->region_hist->nbin * 2, PDC_DOUBLE,
                                                           PDC_CLS_ARRAY));

                        BULKI_put_incremental(histogram, BULKI_singleton_ENTITY("bin", PDC_STRING),
                                              BULKI_ENTITY(region_elt->region_hist->bin,
                                                           region_elt->region_hist->nbin, PDC_UINT64,
                                                           PDC_CLS_ARRAY));

                        BULKI_put_incremental(
                            histogram, BULKI_singleton_ENTITY("incr", PDC_STRING),
                            BULKI_ENTITY(&region_elt->region_hist->incr, 1, PDC_DOUBLE, PDC_CLS_ITEM));

                        BULKI_put_incremental(region_entry, BULKI_singleton_ENTITY("histogram", PDC_STRING),
                                              BULKI_ENTITY(histogram, 1, PDC_BULKI, PDC_CLS_ITEM));
                    }

                    BULKI_ENTITY_append_BULKI_incremental(regions_array, region_entry);
                    n_write_region++;
                }

                if (n_write_region != n_region)
                    LOG_ERROR("Error with number of regions\n");
            }

            BULKI_put_incremental(metadata_obj, BULKI_singleton_ENTITY("regions", PDC_STRING), regions_array);

            BULKI_ENTITY_append_BULKI_incremental(metadata_objs_array, metadata_obj);

            metadata_size++;
            region_count += n_region;
        } // end for metadata entry linked list

        BULKI_put_incremental(hash_entry, BULKI_singleton_ENTITY("metadata_objects", PDC_STRING),
                              metadata_objs_array);

        BULKI_ENTITY_append_BULKI_incremental(metadata_entries_array, hash_entry);
    } // end for hash table metadata entry

    BULKI_put_incremental(checkpoint_bulki, BULKI_singleton_ENTITY("metadata_entries", PDC_STRING),
                          metadata_entries_array);

    // data server regions
    data_server_region_t *region = NULL;
    DL_COUNT(dataserver_region_g, region, n_objs);

    BULKI_Entity *dataserver_regions_array = empty_BULKI_Array_Entity_with_capacity(n_objs > 0 ? n_objs : 1);

    DL_FOREACH(dataserver_region_g, region)
    {
        BULKI *dataserver_obj = BULKI_init(2);

        BULKI_put_incremental(dataserver_obj, BULKI_singleton_ENTITY("obj_id", PDC_STRING),
                              BULKI_ENTITY(&region->obj_id, 1, PDC_UINT64, PDC_CLS_ITEM));

        DL_COUNT(region->region_storage_head, region_elt, n_region);

        BULKI_Entity *ds_regions_array = empty_BULKI_Array_Entity_with_capacity(n_region > 0 ? n_region : 1);
        DL_FOREACH(region->region_storage_head, region_elt)
        {
            BULKI *ds_region = BULKI_init(1);
            BULKI_put_incremental(ds_region, BULKI_singleton_ENTITY("region", PDC_STRING),
                                  BULKI_ENTITY(region_elt, sizeof(region_list_t), PDC_UINT8, PDC_CLS_ARRAY));

            BULKI_ENTITY_append_BULKI_incremental(ds_regions_array, ds_region);
        }

        BULKI_put_incremental(dataserver_obj, BULKI_singleton_ENTITY("regions", PDC_STRING),
                              ds_regions_array);

        BULKI_ENTITY_append_BULKI_incremental(dataserver_regions_array, dataserver_obj);
    }

    BULKI_put_incremental(checkpoint_bulki, BULKI_singleton_ENTITY("dataserver_regions", PDC_STRING),
                          dataserver_regions_array);

    // transfer request metadata query
    BULKI *transfer_query_bulki = NULL;
    ret_value                   = transfer_request_metadata_query_checkpoint_bulki(&transfer_query_bulki);
    if (ret_value != SUCCEED || transfer_query_bulki == NULL) {
        LOG_ERROR("Failed to create transfer query checkpoint\n");
        PGOTO_ERROR(FAIL, "Transfer query checkpoint failed");
    }

    BULKI_put_incremental(checkpoint_bulki, BULKI_singleton_ENTITY("transfer_query", PDC_STRING),
                          BULKI_ENTITY(transfer_query_bulki, 1, PDC_BULKI, PDC_CLS_ITEM));

    // in-flight transformations attached to regions stored on this data server
    BULKI_Entity *transformations_array = PDCtf_checkpoint();
    if (transformations_array == NULL)
        PGOTO_ERROR(FAIL, "Transformation checkpoint failed");
    BULKI_put_incremental(checkpoint_bulki, BULKI_singleton_ENTITY("transformations", PDC_STRING),
                          transformations_array);

    // region-analysis state: PDCan_checkpoint has its own stream format, stored here as one binary blob
    char * analysis_buf  = NULL;
    size_t analysis_size = 0;
    FILE * analysis_fp   = open_memstream(&analysis_buf, &analysis_size);
    if (analysis_fp == NULL)
        PGOTO_ERROR(FAIL, "Failed to open region-analysis checkpoint buffer");
    ret_value = PDCan_checkpoint(analysis_fp);
    if (fclose(analysis_fp) != 0 || ret_value != SUCCEED) {
        free(analysis_buf);
        PGOTO_ERROR(FAIL, "Region-analysis checkpoint failed");
    }
    BULKI_put_incremental(checkpoint_bulki, BULKI_singleton_ENTITY("region_analysis", PDC_STRING),
                          BULKI_ENTITY(analysis_buf, analysis_size, PDC_UINT8, PDC_CLS_ARRAY));
    free(analysis_buf);

    // ========== Serialize and Write ==========
    if (use_tmpfs)
        fd = open(checkpoint_file_local, O_RDWR | O_CREAT | O_TRUNC, 0600);
    else
        fd = open(checkpoint_file, O_RDWR | O_CREAT | O_TRUNC, 0600);
    if (fd < 0)
        PGOTO_ERROR(FAIL, "Failed to open checkpoint file");
    file = fdopen(fd, "wb");
    if (file == NULL) {
        close(fd);
        PGOTO_ERROR(FAIL, "Checkpoint file open error");
    }

    // note: BULKI_Entity_serialize_to_file() still do in-memory serialization
    // note: need to implement a streaming file writing without in-memory serialization
    BULKI_serialize_to_file(checkpoint_bulki, file);
    file = NULL; // file was closed by BULKI_serialize_to_file()

    // Clean up
    BULKI_free(checkpoint_bulki, 1);

    if (use_tmpfs) {
#ifdef PDC_TIMING
        gettimeofday(&pdc_timer_end_rank, 0);
        checkpoint_time = PDC_get_elapsed_time_double(&pdc_timer_start, &pdc_timer_end_rank);
        LOG_INFO("Write to tmpfs took %7.2fs\n", checkpoint_time);
#endif
        // Copy from /tmp to target under $PDC_TMPDIR
        if (rename(checkpoint_file_local, checkpoint_file) != 0)
            PGOTO_ERROR(FAIL, "rename checkpoint failed\n");
    }

    gettimeofday(&pdc_timer_end_rank, 0);
    checkpoint_time_rank = PDC_get_elapsed_time_double(&pdc_timer_start, &pdc_timer_end_rank);

    int all_metadata_size, all_region_count;
#ifdef ENABLE_MPI
    MPI_Reduce(&metadata_size, &all_metadata_size, 1, MPI_INT, MPI_SUM, 0, MPI_COMM_WORLD);
    MPI_Reduce(&region_count, &all_region_count, 1, MPI_INT, MPI_SUM, 0, MPI_COMM_WORLD);
#else
    all_metadata_size = metadata_size;
    all_region_count  = region_count;
#endif

    LOG_INFO("Checkpointed %10d objects, with %10d regions, took %7.2fs\n", metadata_size, region_count,
             checkpoint_time_rank);

    gettimeofday(&pdc_timer_end, 0);
    checkpoint_time = PDC_get_elapsed_time_double(&pdc_timer_start, &pdc_timer_end);

    if (pdc_server_rank_g == 0)
        LOG_WARNING("Rank[ALL]: Total checkpoint time = %.6f\n", checkpoint_time);

    if (pdc_server_rank_g == 0) {
        LOG_INFO("Checkpointed %10d objects, with %10d regions \n", all_metadata_size, all_region_count);
    }

#ifdef PDC_ENABLE_IDIOMS
    metadata_index_dump(pdc_server_tmp_dir_g, pdc_server_rank_g);
#endif

done:
    if (pdc_server_rank_g == 0)
        LOG_WARNING("Checkpointing done\n");
    FUNC_LEAVE(ret_value);
} // End Checkpoint

int
region_cmp(region_list_t *a, region_list_t *b)
{
    FUNC_ENTER(NULL);

    int unit_size = a->ndim * sizeof(uint64_t);

    FUNC_LEAVE(memcmp(a->start, b->start, unit_size));
}

/*
 * Load metadata from checkpoint file in persistant storage
 *
 * \param  filename[IN]     Checkpoint file name
 *
 * \return Non-negative on success/Negative on failure
 */
perr_t
PDC_Server_restart(char *filename)
{
    FUNC_ENTER(NULL);

    if (pdc_server_rank_g == 0)
        LOG_WARNING("Restart from checkpoint start\n");

    perr_t                       ret_value = SUCCEED;
    int                          i, nobj = 0, all_nobj = 0, all_n_region, total_region = 0;
    int                          all_cont = 0;
    pdc_metadata_t *             metadata, *elt;
    region_list_t *              region_list;
    pdc_hash_table_entry_head *  entry;
    pdc_cont_hash_table_entry_t *cont_entry;
    uint32_t *                   hash_key;
    unsigned                     idx;

    // BULKI-specific variables
    BULKI *       checkpoint_bulki         = NULL;
    BULKI_Entity *containers_array         = NULL;
    BULKI_Entity *metadata_entries_array   = NULL;
    BULKI_Entity *dataserver_regions_array = NULL;
    FILE *        file                     = NULL;

#if defined(PDC_TIMING) || defined(ENABLE_MPI)
    double start = MPI_Wtime();
#endif

    // init hash table
    ret_value = PDC_Server_init_hash_table();
    if (ret_value != SUCCEED)
        PGOTO_ERROR(FAIL, "Error with PDC_Server_init_hash_table");

    // open file
    file = fopen(filename, "rb");
    if (file == NULL) {
        PGOTO_ERROR(FAIL, "Error with fopen, filename: [%s]", filename);
    }

    // note: BULKI_deserialize_from_file will close the file
    checkpoint_bulki = BULKI_deserialize_from_file(file);
    file             = NULL; // File was closed by BULKI_deserialize_from_file

    if (checkpoint_bulki == NULL) {
        LOG_ERROR("Failed to deserialize checkpoint file\n");
        PGOTO_ERROR(FAIL, "Deserialization failed");
    }

    // read and validate bulki version
    BULKI_Entity *version_entity =
        BULKI_get(checkpoint_bulki, BULKI_singleton_ENTITY("version_number", PDC_STRING));
    if (version_entity == NULL)
        PGOTO_ERROR(FAIL, "Missing version_number in checkpoint");
    BULKI_Entity *expected_version = BULKI_ENTITY(PDC_CHECKPOINT_MAGIC_CURRENT, 1, PDC_STRING, PDC_CLS_ITEM);
    int           equal            = BULKI_Entity_equal(version_entity, expected_version);
    BULKI_Entity_free(expected_version, 1);
    if (!equal) {
        LOG_ERROR("Checkpoint version mismatch: expected '%s', found '%s'\n", PDC_CHECKPOINT_MAGIC_CURRENT,
                  version_entity ? (char *)version_entity->data : "NULL");
        PGOTO_ERROR(FAIL, "Checkpoint version mismatch");
    }

    // Restore this rank's next-object-id counter -- must happen before any
    // new object gets created on this rank, or it silently reissues an ID
    // already used by an object this same checkpoint reloaded (see the
    // comment on the matching put in PDC_Server_checkpoint).
    BULKI_Entity *next_obj_id_ent =
        BULKI_get(checkpoint_bulki, BULKI_singleton_ENTITY("next_obj_id", PDC_STRING));
    if (next_obj_id_ent != NULL && next_obj_id_ent->data != NULL) {
        uint64_t next_obj_id;
        memcpy(&next_obj_id, next_obj_id_ent->data, sizeof(uint64_t));
        pdc_id_seq_g = next_obj_id;
    }
    else
        LOG_WARNING("Checkpoint has no next_obj_id, new objects may reuse existing object IDs\n");

    // restore containers
    containers_array = BULKI_get(checkpoint_bulki, BULKI_singleton_ENTITY("containers", PDC_STRING));

    if (containers_array != NULL && containers_array->pdc_type == PDC_BULKI) {
        BULKI_Entity_Iterator *cont_iter = Bent_iterator_init(containers_array, NULL, PDC_BULKI);
        all_cont                         = containers_array->count;

        while (Bent_iterator_has_next_BULKI(cont_iter)) {
            BULKI *container_entry = Bent_iterator_next_BULKI(cont_iter);

            // Extract hash key
            BULKI_Entity *hash_key_ent =
                BULKI_get(container_entry, BULKI_singleton_ENTITY("hash_key", PDC_STRING));
            if (hash_key_ent == NULL || hash_key_ent->data == NULL)
                PGOTO_ERROR(FAIL, "Missing container hash_key in checkpoint");
            hash_key = (uint32_t *)PDC_malloc(sizeof(uint32_t));
            memcpy(hash_key, hash_key_ent->data, sizeof(uint32_t));
            total_mem_usage_g += sizeof(uint32_t);

            // Extract container data
            BULKI_Entity *cont_data_ent =
                BULKI_get(container_entry, BULKI_singleton_ENTITY("cont_data", PDC_STRING));
            if (cont_data_ent == NULL || cont_data_ent->data == NULL)
                PGOTO_ERROR(FAIL, "Missing container cont_data in checkpoint");
            cont_entry = (pdc_cont_hash_table_entry_t *)PDC_malloc(sizeof(pdc_cont_hash_table_entry_t));
            memcpy(cont_entry, cont_data_ent->data, sizeof(pdc_cont_hash_table_entry_t));
            total_mem_usage_g += sizeof(pdc_cont_hash_table_entry_t);

#ifdef ENABLE_MULTITHREAD
            hg_thread_mutex_lock(&pdc_container_hash_table_mutex_g);
#endif
            if (hash_table_insert(container_hash_table_g, hash_key, cont_entry) != 1) {
                LOG_ERROR("Hash table insert failed\n");
                ret_value = FAIL;
            }
#ifdef ENABLE_MULTITHREAD
            hg_thread_mutex_unlock(&pdc_container_hash_table_mutex_g);
#endif
        }
    }

    // restore metadata
    metadata_entries_array =
        BULKI_get(checkpoint_bulki, BULKI_singleton_ENTITY("metadata_entries", PDC_STRING));

    if (metadata_entries_array != NULL && metadata_entries_array->pdc_type == PDC_BULKI) {
        BULKI_Entity_Iterator *entry_iter = Bent_iterator_init(metadata_entries_array, NULL, PDC_BULKI);

        while (Bent_iterator_has_next_BULKI(entry_iter)) {
            BULKI *hash_entry = Bent_iterator_next_BULKI(entry_iter);

            // extract n_obj
            BULKI_Entity *n_obj_ent = BULKI_get(hash_entry, BULKI_singleton_ENTITY("n_obj", PDC_STRING));
            int           count;
            if (n_obj_ent == NULL)
                PGOTO_ERROR(FAIL, "Missing n_obj in checkpoint metadata entry");
            memcpy(&count, n_obj_ent->data, sizeof(int));
            if (count <= 0 || count > PDC_CHECKPOINT_MAX_METADATA_COUNT)
                PGOTO_ERROR(FAIL, "Suspicious count value %d from checkpoint", count);

            // extract hash key
            BULKI_Entity *hash_key_ent =
                BULKI_get(hash_entry, BULKI_singleton_ENTITY("hash_key", PDC_STRING));
            if (hash_key_ent == NULL || hash_key_ent->data == NULL)
                PGOTO_ERROR(FAIL, "Missing hash_key in checkpoint metadata entry");
            hash_key = (uint32_t *)PDC_malloc(sizeof(uint32_t));
            memcpy(hash_key, hash_key_ent->data, sizeof(uint32_t));
            total_mem_usage_g += sizeof(uint32_t);

            // Reconstruct hash table
            entry           = (pdc_hash_table_entry_head *)PDC_malloc(sizeof(pdc_hash_table_entry_head));
            entry->n_obj    = 0;
            entry->bloom    = NULL;
            entry->metadata = NULL;
            // Init hash table metadata (w/ bloom) with first obj
            PDC_Server_hash_table_list_init(entry, hash_key);

            metadata = (pdc_metadata_t *)PDC_calloc(count, sizeof(pdc_metadata_t));

            // extract metadata objects array
            BULKI_Entity *metadata_objs_array =
                BULKI_get(hash_entry, BULKI_singleton_ENTITY("metadata_objects", PDC_STRING));

            if (metadata_objs_array != NULL && metadata_objs_array->pdc_type == PDC_BULKI) {
                BULKI_Entity_Iterator *obj_iter = Bent_iterator_init(metadata_objs_array, NULL, PDC_BULKI);
                i                               = 0;

                while (Bent_iterator_has_next_BULKI(obj_iter) && i < count) {
                    BULKI *metadata_obj = Bent_iterator_next_BULKI(obj_iter);

                    // extract metadata structure
                    BULKI_Entity *metadata_ent =
                        BULKI_get(metadata_obj, BULKI_singleton_ENTITY("metadata", PDC_STRING));
                    if (metadata_ent == NULL || metadata_ent->data == NULL)
                        PGOTO_ERROR(FAIL, "Missing metadata in checkpoint");
                    memcpy(metadata + i, metadata_ent->data, sizeof(pdc_metadata_t));

                    // initialize pointers
                    (metadata + i)->storage_region_list_head       = NULL;
                    (metadata + i)->region_lock_head               = NULL;
                    (metadata + i)->region_map_head                = NULL;
                    (metadata + i)->region_buf_map_head            = NULL;
                    (metadata + i)->bloom                          = NULL;
                    (metadata + i)->prev                           = NULL;
                    (metadata + i)->next                           = NULL;
                    (metadata + i)->kvtag_list_head                = NULL;
                    (metadata + i)->all_storage_region_distributed = 0;

                    // restore kv tags
                    BULKI_Entity *kvtags_array =
                        BULKI_get(metadata_obj, BULKI_singleton_ENTITY("kvtags", PDC_STRING));

                    if (kvtags_array != NULL && kvtags_array->pdc_type == PDC_BULKI) {
                        BULKI_Entity_Iterator *kvtag_iter = Bent_iterator_init(kvtags_array, NULL, PDC_BULKI);

                        while (Bent_iterator_has_next_BULKI(kvtag_iter)) {
                            BULKI *kvtag_entry = Bent_iterator_next_BULKI(kvtag_iter);

                            pdc_kvtag_list_t *kvtag_list =
                                (pdc_kvtag_list_t *)PDC_calloc(1, sizeof(pdc_kvtag_list_t));
                            kvtag_list->kvtag = (pdc_kvtag_t *)PDC_malloc(sizeof(pdc_kvtag_t));

                            // extract key
                            BULKI_Entity *key_ent =
                                BULKI_get(kvtag_entry, BULKI_singleton_ENTITY("key", PDC_STRING));

                            if (key_ent == NULL || key_ent->data == NULL)
                                PGOTO_ERROR(FAIL, "Invalid kvtag key in checkpoint");

                            int key_len = (int)strlen((char *)key_ent->data) + 1;
                            if (key_len <= 0 || key_len > PDC_CHECKPOINT_MAX_KVTAG_KEY_LEN)
                                PGOTO_ERROR(FAIL, "Invalid key_len %d in checkpoint", key_len);

                            kvtag_list->kvtag->name = PDC_malloc(key_len);
                            memcpy(kvtag_list->kvtag->name, key_ent->data, key_len);

                            // extract size
                            BULKI_Entity *size_ent =
                                BULKI_get(kvtag_entry, BULKI_singleton_ENTITY("size", PDC_STRING));
                            if (size_ent == NULL)
                                PGOTO_ERROR(FAIL, "Missing kvtag size in checkpoint");
                            uint32_t kv_size;
                            memcpy(&kv_size, size_ent->data, sizeof(uint32_t));
                            if (kv_size == 0 || kv_size > PDC_CHECKPOINT_MAX_KVTAG_SIZE)
                                PGOTO_ERROR(FAIL, "Invalid kvtag size in checkpoint");
                            kvtag_list->kvtag->size = kv_size;

                            // extract type
                            BULKI_Entity *type_ent =
                                BULKI_get(kvtag_entry, BULKI_singleton_ENTITY("type", PDC_STRING));
                            if (type_ent == NULL)
                                PGOTO_ERROR(FAIL, "Missing kvtag type in checkpoint");
                            memcpy(&kvtag_list->kvtag->type, type_ent->data, sizeof(int8_t));

                            // extract value
                            BULKI_Entity *value_ent =
                                BULKI_get(kvtag_entry, BULKI_singleton_ENTITY("value", PDC_STRING));
                            if (value_ent == NULL || value_ent->count != kv_size)
                                PGOTO_ERROR(FAIL, "Invalid kvtag value size in checkpoint");
                            kvtag_list->kvtag->value = PDC_malloc((size_t)kv_size);
                            memcpy(kvtag_list->kvtag->value, value_ent->data, (size_t)kv_size);

                            DL_APPEND((metadata + i)->kvtag_list_head, kvtag_list);
                        }
                    }

                    // restore storage regions
                    BULKI_Entity *regions_array =
                        BULKI_get(metadata_obj, BULKI_singleton_ENTITY("regions", PDC_STRING));

                    int n_region = 0;
                    if (regions_array != NULL && regions_array->pdc_type == PDC_BULKI) {
                        n_region = regions_array->count;
                        if (n_region < 0 || n_region > PDC_CHECKPOINT_MAX_REGION_COUNT)
                            PGOTO_ERROR(FAIL, "Suspicious n_region value %d from checkpoint", n_region);
                        BULKI_Entity_Iterator *region_iter =
                            Bent_iterator_init(regions_array, NULL, PDC_BULKI);

                        while (Bent_iterator_has_next_BULKI(region_iter)) {
                            BULKI *region_entry = Bent_iterator_next_BULKI(region_iter);

                            region_list = (region_list_t *)PDC_malloc(sizeof(region_list_t));

                            // extract region structure
                            BULKI_Entity *region_ent =
                                BULKI_get(region_entry, BULKI_singleton_ENTITY("region", PDC_STRING));
                            if (region_ent == NULL || region_ent->data == NULL)
                                PGOTO_ERROR(FAIL, "Missing region in checkpoint");
                            memcpy(region_list, region_ent->data, sizeof(region_list_t));
                            region_list->region_hist = NULL; // pointer in blob is stale

                            // extract histogram flag
                            BULKI_Entity *has_hist_ent =
                                BULKI_get(region_entry, BULKI_singleton_ENTITY("has_hist", PDC_STRING));
                            if (has_hist_ent == NULL)
                                PGOTO_ERROR(FAIL, "Missing has_hist in checkpoint");
                            int has_hist;
                            memcpy(&has_hist, has_hist_ent->data, sizeof(int));

                            if (has_hist == 1) {
                                BULKI_Entity *histogram_ent =
                                    BULKI_get(region_entry, BULKI_singleton_ENTITY("histogram", PDC_STRING));

                                if (histogram_ent != NULL && histogram_ent->pdc_type == PDC_BULKI) {
                                    BULKI *histogram = (BULKI *)histogram_ent->data;

                                    region_list->region_hist =
                                        (pdc_histogram_t *)PDC_malloc(sizeof(pdc_histogram_t));

                                    BULKI_Entity *dtype_ent =
                                        BULKI_get(histogram, BULKI_singleton_ENTITY("dtype", PDC_STRING));
                                    if (dtype_ent == NULL)
                                        PGOTO_ERROR(FAIL, "Missing histogram dtype in checkpoint");
                                    memcpy(&region_list->region_hist->dtype, dtype_ent->data, sizeof(int));

                                    BULKI_Entity *nbin_ent =
                                        BULKI_get(histogram, BULKI_singleton_ENTITY("nbin", PDC_STRING));
                                    int nbin;
                                    if (nbin_ent == NULL)
                                        PGOTO_ERROR(FAIL, "Missing histogram nbin in checkpoint");
                                    memcpy(&nbin, nbin_ent->data, sizeof(int));
                                    if (nbin <= 0 || nbin > PDC_CHECKPOINT_MAX_HIST_NBIN)
                                        PGOTO_ERROR(FAIL, "Invalid histogram nbin %d in checkpoint", nbin);
                                    region_list->region_hist->nbin = nbin;

                                    BULKI_Entity *range_ent =
                                        BULKI_get(histogram, BULKI_singleton_ENTITY("range", PDC_STRING));
                                    if (range_ent == NULL || range_ent->data == NULL)
                                        PGOTO_ERROR(FAIL, "Missing histogram range in checkpoint");
                                    region_list->region_hist->range =
                                        (double *)PDC_malloc(sizeof(double) * (size_t)nbin * 2);
                                    memcpy(region_list->region_hist->range, range_ent->data,
                                           sizeof(double) * (size_t)nbin * 2);

                                    BULKI_Entity *bin_ent =
                                        BULKI_get(histogram, BULKI_singleton_ENTITY("bin", PDC_STRING));
                                    if (bin_ent == NULL || bin_ent->data == NULL)
                                        PGOTO_ERROR(FAIL, "Missing histogram bin in checkpoint");
                                    region_list->region_hist->bin =
                                        (uint64_t *)PDC_malloc(sizeof(uint64_t) * (size_t)nbin);
                                    memcpy(region_list->region_hist->bin, bin_ent->data,
                                           sizeof(uint64_t) * (size_t)nbin);

                                    BULKI_Entity *incr_ent =
                                        BULKI_get(histogram, BULKI_singleton_ENTITY("incr", PDC_STRING));
                                    if (incr_ent == NULL)
                                        PGOTO_ERROR(FAIL, "Missing histogram incr in checkpoint");
                                    memcpy(&region_list->region_hist->incr, incr_ent->data, sizeof(double));
                                }
                            }

                            // initialize region_list fields
                            region_list->buf       = NULL;
                            region_list->data_size = 1;
                            for (idx = 0; idx < region_list->ndim; idx++)
                                region_list->data_size *= region_list->count[idx];
                            region_list->is_data_ready            = 0;
                            region_list->shm_fd                   = 0;
                            region_list->meta                     = (metadata + i);
                            region_list->prev                     = NULL;
                            region_list->next                     = NULL;
                            region_list->overlap_storage_regions  = NULL;
                            region_list->n_overlap_storage_region = 0;
                            hg_atomic_init32(&(region_list->buf_map_refcount), 0);
                            region_list->reg_dirty_from_buf = 0;
                            region_list->access_type        = PDC_NA;
                            region_list->bulk_handle        = NULL;
                            region_list->lock_handle        = NULL;
                            region_list->addr               = NULL;
                            region_list->obj_id             = (metadata + i)->obj_id;
                            region_list->reg_id             = 0;
                            region_list->from_obj_id        = 0;
                            region_list->client_id          = 0;
                            region_list->is_io_done         = 0;
                            region_list->is_shm_closed      = 0;
                            region_list->seq_id             = 0;
                            region_list->sent_to_server     = 0;
                            region_list->io_cache_region    = NULL;

                            memset(region_list->shm_addr, 0, ADDR_MAX);
                            memset(region_list->client_ids, 0,
                                   PDC_SERVER_MAX_PROC_PER_NODE * sizeof(uint32_t));

                            if (strstr(region_list->storage_location, "/global/cscratch") != NULL) {
                                region_list->data_loc_type = PDC_LUSTRE;
                            }

                            DL_APPEND((metadata + i)->storage_region_list_head, region_list);
                        }
                    }

                    total_region += n_region;
                    DL_SORT((metadata + i)->storage_region_list_head, region_cmp);

                    i++;
                }
            }

            nobj += count;
            total_mem_usage_g += sizeof(pdc_hash_table_entry_head);
            total_mem_usage_g += (sizeof(pdc_metadata_t) * count);

            entry->metadata = NULL;

            // insert metadata to hash table
            for (i = 0; i < count; i++) {
                elt       = metadata + i;
                ret_value = PDC_Server_hash_table_list_insert(entry, elt);
                if (ret_value != SUCCEED)
                    PGOTO_ERROR(FAIL, "Error with hash table recovering from checkpoint file");
            }
        }
    }

    // restore data server regions
    dataserver_regions_array =
        BULKI_get(checkpoint_bulki, BULKI_singleton_ENTITY("dataserver_regions", PDC_STRING));

    if (dataserver_regions_array != NULL && dataserver_regions_array->pdc_type == PDC_BULKI) {
        BULKI_Entity_Iterator *ds_iter = Bent_iterator_init(dataserver_regions_array, NULL, PDC_BULKI);

        while (Bent_iterator_has_next_BULKI(ds_iter)) {
            BULKI *dataserver_obj = Bent_iterator_next_BULKI(ds_iter);

            data_server_region_t *new_obj_reg =
                (data_server_region_t *)PDC_calloc(1, sizeof(struct data_server_region_t));
            new_obj_reg->fd               = -1;
            new_obj_reg->storage_location = (char *)PDC_malloc(sizeof(char) * ADDR_MAX);

            // extract obj_id
            BULKI_Entity *obj_id_ent =
                BULKI_get(dataserver_obj, BULKI_singleton_ENTITY("obj_id", PDC_STRING));
            if (obj_id_ent == NULL || obj_id_ent->data == NULL)
                PGOTO_ERROR(FAIL, "Missing or invalid obj_id in dataserver_regions checkpoint entry");
            memcpy(&new_obj_reg->obj_id, obj_id_ent->data, sizeof(uint64_t));

            // extract regions
            BULKI_Entity *ds_regions_array =
                BULKI_get(dataserver_obj, BULKI_singleton_ENTITY("regions", PDC_STRING));

            if (ds_regions_array != NULL && ds_regions_array->pdc_type == PDC_BULKI) {
                int ds_n_region = ds_regions_array->count;
                if (ds_n_region < 0 || ds_n_region > PDC_CHECKPOINT_MAX_REGION_COUNT)
                    PGOTO_ERROR(FAIL, "Suspicious dataserver n_region value %d from checkpoint", ds_n_region);
                BULKI_Entity_Iterator *ds_region_iter = Bent_iterator_init(ds_regions_array, NULL, PDC_BULKI);

                while (Bent_iterator_has_next_BULKI(ds_region_iter)) {
                    BULKI *ds_region = Bent_iterator_next_BULKI(ds_region_iter);

                    region_list = (region_list_t *)PDC_malloc(sizeof(region_list_t));

                    BULKI_Entity *region_ent =
                        BULKI_get(ds_region, BULKI_singleton_ENTITY("region", PDC_STRING));
                    if (region_ent == NULL || region_ent->data == NULL)
                        PGOTO_ERROR(FAIL, "Missing/invalid dataserver region blob in checkpoint");
                    memcpy(region_list, region_ent->data, sizeof(region_list_t));
                    region_list->region_hist = NULL; // pointer in blob is stale; rebuilt below if present

                    // initialize fields (similar to above)
                    region_list->buf       = NULL;
                    region_list->data_size = 1;
                    for (idx = 0; idx < region_list->ndim; idx++)
                        region_list->data_size *= region_list->count[idx];
                    region_list->is_data_ready            = 0;
                    region_list->shm_fd                   = 0;
                    region_list->meta                     = NULL;
                    region_list->prev                     = NULL;
                    region_list->next                     = NULL;
                    region_list->overlap_storage_regions  = NULL;
                    region_list->n_overlap_storage_region = 0;
                    hg_atomic_init32(&(region_list->buf_map_refcount), 0);
                    region_list->reg_dirty_from_buf = 0;
                    region_list->access_type        = PDC_NA;

                    DL_APPEND(new_obj_reg->region_storage_head, region_list);
                }
            }

            DL_APPEND(dataserver_region_g, new_obj_reg);
        }
    }

    // restore transfer query
    BULKI_Entity *transfer_query_ent =
        BULKI_get(checkpoint_bulki, BULKI_singleton_ENTITY("transfer_query", PDC_STRING));

    if (transfer_query_ent != NULL && transfer_query_ent->pdc_type == PDC_BULKI) {
        // Extract the nested BULKI containing transfer query data
        BULKI *transfer_query_bulki = (BULKI *)transfer_query_ent->data;

        // initialize transfer query system with BULKI checkpoint
        ret_value = transfer_request_metadata_query_init_bulki(pdc_server_size_g, transfer_query_bulki);
        if (ret_value != SUCCEED) {
            LOG_ERROR("Failed to restore transfer query from checkpoint\n");
            PGOTO_ERROR(FAIL, "Transfer query restoration failed");
        }
    }
    else {
        // note: no transfer query data in checkpoint, initialize fresh
        ret_value = transfer_request_metadata_query_init_bulki(pdc_server_size_g, NULL);
        if (ret_value != SUCCEED) {
            LOG_ERROR("Failed to initialize transfer query system\n");
            PGOTO_ERROR(FAIL, "Transfer query initialization failed");
        }
    }

    // restore in-flight transformations (absent in checkpoints from servers without them)
    BULKI_Entity *transformations_array =
        BULKI_get(checkpoint_bulki, BULKI_singleton_ENTITY("transformations", PDC_STRING));
    if (transformations_array != NULL && PDCtf_restart_init(transformations_array) != SUCCEED)
        PGOTO_ERROR(FAIL, "Transformation restoration failed");

    // restore region-analysis state
    BULKI_Entity *analysis_ent =
        BULKI_get(checkpoint_bulki, BULKI_singleton_ENTITY("region_analysis", PDC_STRING));
    if (analysis_ent != NULL && analysis_ent->data != NULL && analysis_ent->count > 0) {
        FILE *analysis_fp = fmemopen(analysis_ent->data, analysis_ent->count, "rb");
        if (analysis_fp == NULL)
            PGOTO_ERROR(FAIL, "Failed to open region-analysis checkpoint buffer");
        ret_value = PDCan_restart_init(analysis_fp);
        fclose(analysis_fp);
        if (ret_value != SUCCEED)
            PGOTO_ERROR(FAIL, "Region-analysis restoration failed");
    }

    // clean up
    BULKI_free(checkpoint_bulki, 1);

#ifdef ENABLE_MPI
    MPI_Reduce(&nobj, &all_nobj, 1, MPI_INT, MPI_SUM, 0, MPI_COMM_WORLD);
    MPI_Reduce(&total_region, &all_n_region, 1, MPI_INT, MPI_SUM, 0, MPI_COMM_WORLD);
#else
    all_nobj          = nobj;
    all_n_region      = total_region;
#endif

    if (pdc_server_rank_g == 0) {
        LOG_INFO("Server restarted from saved session, "
                 "successfully loaded %d containers, %d objects, %d regions...\n",
                 all_cont, all_nobj, all_n_region);
    }

done:
#ifdef PDC_TIMING
    pdc_server_timings->PDCserver_restart += MPI_Wtime() - start;
#endif

#ifdef ENABLE_MPI
    MPI_Barrier(MPI_COMM_WORLD);
    if (!pdc_server_rank_g) {
        LOG_INFO("total restart time = %lf\n", MPI_Wtime() - start);
    }
#endif
    // ensure file is closed if error occurred before BULKI_deserialize_from_file
    if (file != NULL) {
        fclose(file);
    }

    if (pdc_server_rank_g == 0)
        LOG_WARNING("Restart from checkpoint done\n");
    FUNC_LEAVE(ret_value);
}

#ifdef ENABLE_MULTITHREAD
/*
 * Multi-thread Mercury progess
 *
 * \return Non-negative on success/Negative on failure
 */
static HG_THREAD_RETURN_TYPE
hg_progress_thread(void *arg)
{
    FUNC_ENTER(NULL);

    hg_context_t *        context = (hg_context_t *)arg;
    HG_THREAD_RETURN_TYPE tret    = (HG_THREAD_RETURN_TYPE)0;
    hg_return_t           ret     = HG_SUCCESS;

    do {
        if (hg_atomic_cas32(&close_server_g, 1, 1))
            break;

        ret = HG_Progress(context, 100);
#ifndef ENABLE_WAIT_DATA
        PDC_Data_Server_check_unmap();
#endif
    } while (ret == HG_SUCCESS || ret == HG_TIMEOUT);

    hg_thread_exit(tret);

    FUNC_LEAVE(tret);
}

/*
 * Multithread Mercury server to trigger and progress
 *
 * \return Non-negative on success/Negative on failure
 */
static perr_t
PDC_Server_multithread_loop(hg_context_t *context)
{
    FUNC_ENTER(NULL);

    perr_t      ret_value = SUCCEED;
    hg_thread_t progress_thread;
    hg_return_t ret = HG_SUCCESS;

    hg_thread_create(&progress_thread, hg_progress_thread, context);

    do {
        if (hg_atomic_get32(&close_server_g))
            break;

        ret = HG_Trigger(context, 0, 1, NULL);
    } while (ret == HG_SUCCESS || ret == HG_TIMEOUT);

    hg_thread_join(progress_thread);

    // Destory pool
    hg_thread_pool_destroy(hg_test_thread_pool_g);

    FUNC_LEAVE(ret_value);
}
#endif

/*
 * Single-thread Mercury server to trigger and progress
 *
 * \return Non-negative on success/Negative on failure
 */
#ifndef ENABLE_MULTITHREAD
static perr_t
PDC_Server_loop(hg_context_t *hg_context)
{
    FUNC_ENTER(NULL);

    perr_t       ret_value = SUCCEED;
    hg_return_t  hg_ret;
    unsigned int actual_count;
#ifdef PDC_ENABLE_CHECKPOINT
    int     checkpoint_interval  = 1;
    clock_t last_checkpoint_time = 0, cur_time;
#endif

    /* Poke progress engine and check for events */
    do {
#ifdef PDC_ENABLE_CHECKPOINT
        checkpoint_interval++;
        // Avoid calling clock() every operation
        if (pdc_disable_checkpoint_g == 0 && checkpoint_interval % PDC_CHECKPOINT_CHK_OP_INTERVAL == 0) {
            cur_time            = clock();
            double elapsed_time = ((double)(cur_time - last_checkpoint_time)) / CLOCKS_PER_SEC;
            // Do not checkpoint too often, has a min time interval between checkpoints
            if (elapsed_time > PDC_CHECKPOINT_MIN_INTERVAL_SEC) {
                PDC_Server_checkpoint();
                last_checkpoint_time = clock();
                checkpoint_interval  = 1;
            }
        }
#endif

        actual_count = 0;
        do {
            hg_ret = HG_Trigger(hg_context, 0 /* timeout */, 1 /* max count */, &actual_count);
        } while ((hg_ret == HG_SUCCESS) && actual_count);

        if (hg_atomic_cas32(&close_server_g, 1, 1))
            break;
        hg_ret = HG_Progress(hg_context, 200);
    } while (hg_ret == HG_SUCCESS || hg_ret == HG_TIMEOUT);

    if (hg_ret == HG_SUCCESS)
        ret_value = SUCCEED;
    else
        ret_value = FAIL;

    FUNC_LEAVE(ret_value);
}
#endif

#ifdef ENABLE_TIMING
static void
PDC_print_IO_stats()
{
    FUNC_ENTER(NULL);

    // Debug print
    double write_time_max, write_time_min, write_time_avg;
    double read_time_max, read_time_min, read_time_avg;
    double open_time_max, open_time_min, open_time_avg;
    double fsync_time_max, fsync_time_min, fsync_time_avg;
    double total_io_max, total_io_min, total_io_avg;
    double update_time_max, update_time_min, update_time_avg;
    double get_info_time_max, get_info_time_min, get_info_time_avg;
    double io_elapsed_time_max, io_elapsed_time_min, io_elapsed_time_avg;

#ifdef ENABLE_MPI
    MPI_Reduce(&server_write_time_g, &write_time_max, 1, MPI_DOUBLE, MPI_MAX, 0, MPI_COMM_WORLD);
    MPI_Reduce(&server_write_time_g, &write_time_min, 1, MPI_DOUBLE, MPI_MIN, 0, MPI_COMM_WORLD);
    MPI_Reduce(&server_write_time_g, &write_time_avg, 1, MPI_DOUBLE, MPI_SUM, 0, MPI_COMM_WORLD);
    write_time_avg /= pdc_server_size_g;

    MPI_Reduce(&server_read_time_g, &read_time_max, 1, MPI_DOUBLE, MPI_MAX, 0, MPI_COMM_WORLD);
    MPI_Reduce(&server_read_time_g, &read_time_min, 1, MPI_DOUBLE, MPI_MIN, 0, MPI_COMM_WORLD);
    MPI_Reduce(&server_read_time_g, &read_time_avg, 1, MPI_DOUBLE, MPI_SUM, 0, MPI_COMM_WORLD);
    read_time_avg /= pdc_server_size_g;

    MPI_Reduce(&server_fopen_time_g, &open_time_max, 1, MPI_DOUBLE, MPI_MAX, 0, MPI_COMM_WORLD);
    MPI_Reduce(&server_fopen_time_g, &open_time_min, 1, MPI_DOUBLE, MPI_MIN, 0, MPI_COMM_WORLD);
    MPI_Reduce(&server_fopen_time_g, &open_time_avg, 1, MPI_DOUBLE, MPI_SUM, 0, MPI_COMM_WORLD);
    open_time_avg /= pdc_server_size_g;

    MPI_Reduce(&server_fsync_time_g, &fsync_time_max, 1, MPI_DOUBLE, MPI_MAX, 0, MPI_COMM_WORLD);
    MPI_Reduce(&server_fsync_time_g, &fsync_time_min, 1, MPI_DOUBLE, MPI_MIN, 0, MPI_COMM_WORLD);
    MPI_Reduce(&server_fsync_time_g, &fsync_time_avg, 1, MPI_DOUBLE, MPI_SUM, 0, MPI_COMM_WORLD);
    fsync_time_avg /= pdc_server_size_g;

    MPI_Reduce(&server_total_io_time_g, &total_io_max, 1, MPI_DOUBLE, MPI_MAX, 0, MPI_COMM_WORLD);
    MPI_Reduce(&server_total_io_time_g, &total_io_min, 1, MPI_DOUBLE, MPI_MIN, 0, MPI_COMM_WORLD);
    MPI_Reduce(&server_total_io_time_g, &total_io_avg, 1, MPI_DOUBLE, MPI_SUM, 0, MPI_COMM_WORLD);
    total_io_avg /= pdc_server_size_g;

    MPI_Reduce(&server_io_elapsed_time_g, &io_elapsed_time_max, 1, MPI_DOUBLE, MPI_MAX, 0, MPI_COMM_WORLD);
    MPI_Reduce(&server_io_elapsed_time_g, &io_elapsed_time_min, 1, MPI_DOUBLE, MPI_MIN, 0, MPI_COMM_WORLD);
    MPI_Reduce(&server_io_elapsed_time_g, &io_elapsed_time_avg, 1, MPI_DOUBLE, MPI_SUM, 0, MPI_COMM_WORLD);
    io_elapsed_time_avg /= pdc_server_size_g;

    MPI_Reduce(&server_update_region_location_time_g, &update_time_max, 1, MPI_DOUBLE, MPI_MAX, 0,
               MPI_COMM_WORLD);
    MPI_Reduce(&server_update_region_location_time_g, &update_time_min, 1, MPI_DOUBLE, MPI_MIN, 0,
               MPI_COMM_WORLD);
    MPI_Reduce(&server_update_region_location_time_g, &update_time_avg, 1, MPI_DOUBLE, MPI_SUM, 0,
               MPI_COMM_WORLD);
    update_time_avg /= pdc_server_size_g;

    MPI_Reduce(&server_get_storage_info_time_g, &get_info_time_max, 1, MPI_DOUBLE, MPI_MAX, 0,
               MPI_COMM_WORLD);
    MPI_Reduce(&server_get_storage_info_time_g, &get_info_time_min, 1, MPI_DOUBLE, MPI_MIN, 0,
               MPI_COMM_WORLD);
    MPI_Reduce(&server_get_storage_info_time_g, &get_info_time_avg, 1, MPI_DOUBLE, MPI_SUM, 0,
               MPI_COMM_WORLD);
    get_info_time_avg /= pdc_server_size_g;

#else
    write_time_avg = write_time_max = write_time_min = server_write_time_g;
    read_time_avg = read_time_max = read_time_min = server_read_time_g;
    open_time_avg = open_time_max = open_time_min = server_fopen_time_g;
    fsync_time_avg = fsync_time_max = fsync_time_min = server_fsync_time_g;
    total_io_avg = total_io_max = total_io_min = server_total_io_time_g;
    update_time_avg = update_time_max = update_time_min = server_update_region_location_time_g;
    get_info_time_avg = get_info_time_max = get_info_time_min = server_get_storage_info_time_g;
    io_elapsed_time_avg = io_elapsed_time_max = io_elapsed_time_min = server_io_elapsed_time_g;
#endif

    if (pdc_server_rank_g == 0) {
        LOG_JUST_PRINT("IO STATS (MIN, AVG, MAX)\n"
                       "              #fwrite %4d, Tfwrite (%6.2f, %6.2f, %6.2f), %.0f MB\n"
                       "              #fread  %4d, Tfread  (%6.2f, %6.2f, %6.2f), %.0f MB\n"
                       "              #fopen  %4d, Tfopen  (%6.2f, %6.2f, %6.2f)\n"
                       "              Tfsync                (%6.2f, %6.2f, %6.2f)\n"
                       "              Ttotal_IO             (%6.2f, %6.2f, %6.2f)\n"
                       "              Ttotal_IO_elapsed     (%6.2f, %6.2f, %6.2f)\n"
                       "              Tregion_update        (%6.2f, %6.2f, %6.2f)\n"
                       "              Tget_region           (%6.2f, %6.2f, %6.2f)\n"
                       "              #read_bb %4d, size %d MB\n",
                       n_fwrite_g, write_time_min, write_time_avg, write_time_max, fwrite_total_MB, n_fread_g,
                       read_time_min, read_time_avg, read_time_max, fread_total_MB, n_fopen_g, open_time_min,
                       open_time_avg, open_time_max, fsync_time_min, fsync_time_avg, fsync_time_max,
                       total_io_min, total_io_avg, total_io_max, io_elapsed_time_min, io_elapsed_time_avg,
                       io_elapsed_time_max, update_time_min, update_time_avg, update_time_max,
                       get_info_time_min, get_info_time_avg, get_info_time_max, n_read_from_bb_g,
                       read_from_bb_size_g);
    }

    FUNC_LEAVE_VOID();
}
#endif

static void
PDC_Server_mercury_register()
{
    FUNC_ENTER(NULL);

    // Register RPC, metadata related
    PDC_client_test_connect_register(hg_class_g);
    PDC_gen_obj_id_register(hg_class_g);
    PDC_close_server_register(hg_class_g);
    PDC_flush_obj_register(hg_class_g);
    PDC_flush_obj_all_register(hg_class_g);
    PDC_obj_reset_dims_register(hg_class_g);
    PDC_metadata_query_register(hg_class_g);
    PDC_container_query_register(hg_class_g);
    PDC_metadata_delete_register(hg_class_g);
    PDC_metadata_delete_by_id_register(hg_class_g);
    PDC_metadata_update_register(hg_class_g);
    PDC_metadata_add_tag_register(hg_class_g);
    PDC_region_lock_register(hg_class_g);
    PDC_region_release_register(hg_class_g);
    PDC_gen_cont_id_register(hg_class_g);
    PDC_metadata_add_kvtag_register(hg_class_g);
    PDC_metadata_get_kvtag_register(hg_class_g);
    PDC_metadata_del_kvtag_register(hg_class_g);
    PDC_send_rpc_register(hg_class_g);

    // bulk
    PDC_query_partial_register(hg_class_g);
    PDC_query_kvtag_register(hg_class_g);
    PDC_cont_add_del_objs_rpc_register(hg_class_g);
    PDC_cont_add_tags_rpc_register(hg_class_g);
    PDC_query_read_obj_name_rpc_register(hg_class_g);
    PDC_query_read_obj_name_client_rpc_register(hg_class_g);
    PDC_send_shm_bulk_rpc_register(hg_class_g);

    // Region analysis
    PDC_an_attach_region_rpc_register(hg_class_g);

    // Mapping
    PDC_transfer_request_register(hg_class_g);
    PDC_transfer_request_all_register(hg_class_g);
    PDC_transfer_request_metadata_query_register(hg_class_g);
    PDC_transfer_request_metadata_query2_register(hg_class_g);
    PDC_transfer_request_wait_all_register(hg_class_g);
    PDC_transfer_request_wait_register(hg_class_g);
    PDC_transfer_request_status_register(hg_class_g);
    PDC_buf_map_register(hg_class_g);
    PDC_buf_unmap_register(hg_class_g);

    // Data server
    PDC_data_server_read_register(hg_class_g);
    PDC_data_server_write_register(hg_class_g);
    PDC_data_server_read_check_register(hg_class_g);
    PDC_data_server_write_check_register(hg_class_g);

    PDC_send_data_query_rpc_register(hg_class_g);
    PDC_get_sel_data_rpc_register(hg_class_g);

    // DART Index
#ifdef PDC_ENABLE_IDIOMS
    PDC_dart_get_server_info_register(hg_class_g);
    PDC_dart_perform_one_server_register(hg_class_g);
#endif

    // Server to client RPC
    server_lookup_client_register_id_g = PDC_server_lookup_client_register(hg_class_g);
    notify_io_complete_register_id_g   = PDC_notify_io_complete_register(hg_class_g);
    send_nhits_register_id_g           = PDC_send_nhits_register(hg_class_g);
    send_bulk_rpc_register_id_g        = PDC_send_bulk_rpc_register(hg_class_g);

    // Server to server RPC
    get_remote_metadata_register_id_g         = PDC_get_remote_metadata_register(hg_class_g);
    buf_map_server_register_id_g              = PDC_buf_map_server_register(hg_class_g);
    buf_unmap_server_register_id_g            = PDC_buf_unmap_server_register(hg_class_g);
    server_lookup_remote_server_register_id_g = PDC_server_lookup_remote_server_register(hg_class_g);
    update_region_loc_register_id_g           = PDC_update_region_loc_register(hg_class_g);
    notify_region_update_register_id_g        = PDC_notify_region_update_register(hg_class_g);
    get_metadata_by_id_register_id_g          = PDC_get_metadata_by_id_register(hg_class_g);
    bulk_rpc_register_id_g                    = PDC_bulk_rpc_register(hg_class_g);
    storage_meta_name_query_register_id_g     = PDC_storage_meta_name_query_rpc_register(hg_class_g);
    get_storage_meta_name_query_bulk_result_rpc_register_id_g =
        PDC_get_storage_meta_name_query_bulk_result_rpc_register(hg_class_g);
    notify_client_multi_io_complete_rpc_register_id_g =
        PDC_notify_client_multi_io_complete_rpc_register(hg_class_g);
    server_checkpoint_rpc_register_id_g        = PDC_server_checkpoint_rpc_register(hg_class_g);
    send_shm_register_id_g                     = PDC_send_shm_register(hg_class_g);
    send_client_storage_meta_rpc_register_id_g = PDC_send_client_storage_meta_rpc_register(hg_class_g);
    send_read_sel_obj_id_rpc_register_id_g     = PDC_send_read_sel_obj_id_rpc_register(hg_class_g);

    FUNC_LEAVE_VOID();
}

static void
PDC_Server_get_env()
{
    FUNC_ENTER(NULL);

    char *tmp_env_char;
    int   default_nclient_per_node = 31;

    // Set up tmp dir
    tmp_env_char = getenv("PDC_TMPDIR");
    if (tmp_env_char == NULL)
        tmp_env_char = "./pdc_tmp";

    if (strpbrk(tmp_env_char, ";&|`$<>\\") != NULL) {
        fprintf(stderr, "Invalid characters in PDC_TMPDIR, using default\n");
        tmp_env_char = "./pdc_tmp";
    }
    snprintf(pdc_server_tmp_dir_g, TMP_DIR_STRING_LEN, "%s/", tmp_env_char);

    lustre_total_ost_g = 1;
#ifdef ENABLE_LUSTRE
    tmp_env_char = getenv("PDC_LUSTRE_STRIPE_SIZE");
    if (tmp_env_char != NULL) {
        lustre_stripe_size_mb_g = atoi(tmp_env_char);
        // Make sure it is a sane value
        if (lustre_stripe_size_mb_g < 1 || lustre_stripe_size_mb_g > 128) {
            lustre_stripe_size_mb_g = 16;
        }
    }

    lustre_total_ost_g = PDC_LUSTRE_TOTAL_OST;
    if (lustre_total_ost_g < 1) {
        lustre_total_ost_g = 1;
    }
#endif
    // Get data sieving flag
    tmp_env_char = getenv("PDC_DATA_SIEVING");
    if (tmp_env_char != NULL) {
        data_sieving_g = atoi(tmp_env_char);
    }
    else {
        data_sieving_g = 1;
    }

    // Get number of OST per file
    pdc_nost_per_file_g = lustre_total_ost_g;
    tmp_env_char        = getenv("PDC_NOST_PER_FILE");
    if (tmp_env_char != NULL) {
        pdc_nost_per_file_g = atoi(tmp_env_char);
        // Make sure it is a sane value
        if (pdc_nost_per_file_g < 1 || pdc_nost_per_file_g > lustre_total_ost_g) {
            pdc_nost_per_file_g = 1;
        }
    }

    // Get number of clients per node
    tmp_env_char = (getenv("NCLIENT"));
    if (tmp_env_char == NULL)
        nclient_per_node = default_nclient_per_node;
    else
        nclient_per_node = atoi(tmp_env_char);

    // Get bb write percentage
    tmp_env_char = getenv("PDC_BB_WRITE_PERCENT");
    if (tmp_env_char == NULL)
        write_to_bb_percentage_g = 0;
    else
        write_to_bb_percentage_g = atoi(tmp_env_char);

    if (write_to_bb_percentage_g < 0 || write_to_bb_percentage_g > 100)
        write_to_bb_percentage_g = 0;

    // Get debug environment var
    char *is_debug_env = getenv("PDC_DEBUG");
    if (is_debug_env != NULL) {
        is_debug_g = atoi(is_debug_env);
        if (pdc_server_rank_g == 0)
            LOG_INFO("PDC_DEBUG set to %d\n", is_debug_g);
    }

    tmp_env_char = getenv("PDC_GEN_HIST");
    if (tmp_env_char != NULL)
        gen_hist_g = atoi(tmp_env_char);

    tmp_env_char = getenv("PDC_GEN_FASTBIT_IDX");
    if (tmp_env_char != NULL)
        gen_fastbit_idx_g = 1;

    tmp_env_char = getenv("PDC_USE_FASTBIT_IDX");
    if (tmp_env_char != NULL) {
        use_fastbit_idx_g = 1;
        LOG_INFO("Using FastBit for data indexing and querying\n");
    }

    tmp_env_char = getenv("PDC_USE_ROCKSDB");
    if (tmp_env_char != NULL && strcmp(tmp_env_char, "1") == 0) {
        use_rocksdb_g = 1;
        if (pdc_server_rank_g == 0)
            LOG_INFO("Using RocksDB for kvtag\n");
    }

    tmp_env_char = getenv("PDC_USE_SQLITE3");
    if (tmp_env_char != NULL && strcmp(tmp_env_char, "1") == 0) {
        use_sqlite3_g = 1;
        if (pdc_server_rank_g == 0)
            LOG_INFO("Using SQLite3 for kvtag\n");
    }

    tmp_env_char = getenv("PDC_DISABLE_CHECKPOINT");
    if (tmp_env_char != NULL && strcmp(tmp_env_char, "TRUE") == 0) {
        pdc_disable_checkpoint_g = 1;
        if (pdc_server_rank_g == 0)
            LOG_INFO("Checkpoint disabled\n");
    }

    if (pdc_server_rank_g == 0) {
        LOG_INFO("Using [%s] as tmp dir, %d OSTs, %d OSTs per data file, %d%% to BB\n", pdc_server_tmp_dir_g,
                 lustre_total_ost_g, pdc_nost_per_file_g, write_to_bb_percentage_g);
    }

    FUNC_LEAVE_VOID();
}

int
server_run(int argc, char *argv[])
{
    FUNC_ENTER(NULL);

    int    port;
    perr_t ret_value = SUCCEED;

#ifdef ENABLE_MPI
    MPI_Init(&argc, &argv);
    MPI_Comm_rank(MPI_COMM_WORLD, &pdc_server_rank_g);
    MPI_Comm_size(MPI_COMM_WORLD, &pdc_server_size_g);
#else
    pdc_server_rank_g = 0;
    pdc_server_size_g = 1;
#endif

#ifdef PDC_TIMING
    struct timeval start_time;
    struct timeval end_time;
    double         server_init_time;
    gettimeofday(&start_time, 0);

#ifdef ENABLE_MPI
    double start = MPI_Wtime();
    PDC_server_timing_init();
#endif
#endif
    if (argc > 1 && strcmp(argv[1], "restart") == 0) {
        if (pdc_server_rank_g == 0)
            LOG_INFO("Starting server with pre-existing data\n");
        is_restart_g = 1;
    }
    else if (pdc_server_rank_g == 0) {
        LOG_INFO("Starting server with no previous data\n");
    }

    // Init rand seed
    srand(time(NULL));

    // Get environmental variables
    PDC_Server_get_env();

    port      = pdc_server_rank_g % 32 + 7000;
    ret_value = PDC_Server_init(port, &hg_class_g, &hg_context_g);
    if (ret_value != SUCCEED)
        PGOTO_ERROR(FAIL, "Error with PDC_Server_init");
    // Register Mercury RPC/bulk
    PDC_Server_mercury_register();

#ifdef ENABLE_MPI
    // Need a barrier so that all servers finish init before the lookup process
    MPI_Barrier(MPI_COMM_WORLD);
#endif

    // Lookup and get addresses of other servers
    char *lookup_on_demand = getenv("PDC_LOOKUP_ON_DEMAND");
    if (lookup_on_demand != NULL && pdc_server_rank_g == 0)
        LOG_INFO("Rank 0 will lookup other PDC servers on demand\n");
    else
        PDC_Server_lookup_all_servers();

    // Write server addrs to the config file for client to read from
    if (pdc_server_rank_g == 0 &&
        PDC_Server_write_addr_to_file(all_addr_strings_g, pdc_server_size_g) != SUCCEED) {
        LOG_ERROR("Error with write config file\n");
    }
    else if (pdc_server_rank_g == 0)
        LOG_INFO("Succesfully wrote address to config in dir %s\n", pdc_server_tmp_dir_g);

#ifdef ENABLE_ROCKSDB
    if (use_rocksdb_g) {
        /* rocksdb_backup_engine_t *be; */
        rocksdb_options_t *options = rocksdb_options_create();
        rocksdb_options_increase_parallelism(options, 2);
        rocksdb_options_optimize_level_style_compaction(options, 0);
        rocksdb_options_set_create_if_missing(options, 1);

        rocksdb_block_based_table_options_t *table_options = rocksdb_block_based_options_create();
        rocksdb_filterpolicy_t *             filter_policy = rocksdb_filterpolicy_create_bloom(10);
        rocksdb_block_based_options_set_filter_policy(table_options, filter_policy);

        rocksdb_options_set_block_based_table_factory(options, table_options);
        rocksdb_slicetransform_t *slicetransform = rocksdb_slicetransform_create_fixed_prefix(3);
        rocksdb_options_set_prefix_extractor(options, slicetransform);

        char *err = NULL;
        char  rocksdb_path[ADDR_MAX];
        snprintf(rocksdb_path, ADDR_MAX, "/tmp/PDC_rocksdb_%d", pdc_server_rank_g);

        // Remove the in-memory db
        remove_directory(rocksdb_path);

        // Create db
        rocksdb_g = rocksdb_open(options, rocksdb_path, &err);
        assert(!err);
        if (pdc_server_rank_g == 0)
            LOG_INFO("RocksDB initialized\n");
    }

#endif

#ifdef ENABLE_SQLITE3
    if (use_sqlite3_g) {
        char *errMessage = 0;
        char  sqlite3_path[ADDR_MAX];
        snprintf(sqlite3_path, ADDR_MAX, "/tmp/PDC_sqlite3_%d", pdc_server_rank_g);
        sqlite3_open(sqlite3_path, &sqlite3_db_g);

        sqlite3_exec(sqlite3_db_g,
                     "CREATE TABLE objects (objid INTEGER, name TEXT, value_text TEXT, "
                     "value_int INTEGER, value_float REAL, value_double REAL, value_blob BLOB);",
                     0, 0, &errMessage);
        if (errMessage)
            LOG_ERROR("Error from SQLite %s\n", errMessage);

        // Create indexes
        sqlite3_exec(sqlite3_db_g, "CREATE INDEX index_name ON objects(name);", 0, 0, &errMessage);
        if (errMessage)
            LOG_ERROR("Error from SQLite %s\n", errMessage);
        sqlite3_exec(sqlite3_db_g, "CREATE INDEX index_value_int ON objects(value_int);", 0, 0, &errMessage);
        if (errMessage)
            LOG_ERROR("Error from SQLite %s\n", errMessage);
        sqlite3_exec(sqlite3_db_g, "CREATE INDEX index_value_text ON objects(value_text);", 0, 0,
                     &errMessage);
        if (errMessage)
            LOG_ERROR("Error from SQLite %s\n", errMessage);
        sqlite3_exec(sqlite3_db_g, "CREATE INDEX index_value_float ON objects(value_float);", 0, 0,
                     &errMessage);
        if (errMessage)
            LOG_ERROR("Error from SQLite %s\n", errMessage);
        sqlite3_exec(sqlite3_db_g, "CREATE INDEX index_value_double ON objects(value_double);", 0, 0,
                     &errMessage);
        if (errMessage)
            LOG_ERROR("Error from SQLite %s\n", errMessage);
    }
#endif

#ifdef PDC_TIMING
#ifdef ENABLE_MPI
    pdc_server_timings->PDCserver_start_total += MPI_Wtime() - start;
#endif

    gettimeofday(&end_time, 0);
    server_init_time = PDC_get_elapsed_time_double(&start_time, &end_time);
#endif

    if (pdc_server_rank_g == 0) {
#ifdef PDC_TIMING
        LOG_INFO("Total startup time = %.6f\n", server_init_time);
#endif
#ifdef ENABLE_MPI
        LOG_INFO("Server ready!\n\n\n");
#else
        LOG_INFO("Server ready (MPI disabled)\n\n\n");
#endif
    }

    // Main loop to handle Mercury RPC/Bulk requests
#ifdef ENABLE_MULTITHREAD
    PDC_Server_multithread_loop(hg_context_g);
#else
    PDC_Server_loop(hg_context_g);
#endif

#ifdef ENABLE_TIMING
    PDC_print_IO_stats();
#endif

done:
#ifdef ENABLE_ROCKSDB
    if (use_rocksdb_g) {
        char        rocksdb_fname[ADDR_MAX];
        struct stat st;
        snprintf(rocksdb_fname, ADDR_MAX, "/tmp/PDC_rocksdb_%d", pdc_server_rank_g);
        stat(rocksdb_fname, &st);
        LOG_INFO("RocksDB file size %lu\n", st.st_size);

        rocksdb_close(rocksdb_g);
    }
#endif

#ifdef ENABLE_SQLITE3
    if (use_sqlite3_g) {
        char        sqlite3_fname[ADDR_MAX];
        struct stat st;
        snprintf(sqlite3_fname, ADDR_MAX, "/tmp/PDC_sqlite3_%d", pdc_server_rank_g);
        stat(sqlite3_fname, &st);
        LOG_INFO("SQLite3 max memory usage: %llu, DB file size %lu\n", sqlite3_memory_highwater(0),
                 st.st_size);
        sqlite3_close(sqlite3_db_g);
    }
#endif

#ifdef PDC_TIMING
    PDC_server_timing_report();
#endif
    PDC_Server_finalize();
#ifdef ENABLE_MPI
    MPI_Finalize();
#endif

    FUNC_LEAVE(ret_value);
}
