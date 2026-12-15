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

#include "pdc_config.h"

#ifdef ENABLE_MPI
#include "mpi.h"
#endif

#include "pdc_utlist.h"
#include "pdc_hash_table.h"
#include "pdc_dablooms.h"
#include "pdc_interface.h"
#include "pdc_client_server_common.h"
#include "pdc_server_metadata.h"
#include "pdc_server.h"
#include "mercury_hash_table.h"
#include "pdc_malloc.h"
#include "string_utils.h"
#include "pdc_logger.h"

#define BLOOM_TYPE_T counting_bloom_t
#define BLOOM_NEW    new_counting_bloom
#define BLOOM_CHECK  counting_bloom_check
#define BLOOM_ADD    counting_bloom_add
#define BLOOM_REMOVE counting_bloom_remove
#define BLOOM_FREE   free_counting_bloom

// Global hash table for storing metadata
HashTable *metadata_hash_table_g  = NULL;
HashTable *container_hash_table_g = NULL;

// Debug statistics var
int      n_bloom_total_g            = 0;
int      n_bloom_maybe_g            = 0;
double   server_bloom_check_time_g  = 0.0;
double   server_bloom_insert_time_g = 0.0;
double   server_insert_time_g       = 0.0;
double   server_delete_time_g       = 0.0;
double   server_update_time_g       = 0.0;
double   server_hash_insert_time_g  = 0.0;
double   server_bloom_init_time_g   = 0.0;
uint32_t n_metadata_g               = 0;

/*
 * Check if two hash keys are equal
 *
 * \param vlocation1 [IN]       Hash table key
 * \param vlocation2 [IN]       Hash table key
 *
 * \return 1 if two keys are equal, 0 otherwise
 */
static int
PDC_Server_metadata_int_equal(void *vlocation1, void *vlocation2)
{
    FUNC_ENTER(NULL);
    FUNC_LEAVE(*((uint32_t *)vlocation1) == *((uint32_t *)vlocation2));
}

/*
 * Get hash key's location in hash table
 *
 * \param vlocation [IN]        Hash table key
 *
 * \return the location of hash key in the table
 */
static unsigned int
PDC_Server_metadata_int_hash(void *vlocation)
{
    FUNC_ENTER(NULL);
    FUNC_LEAVE(*((uint32_t *)vlocation));
}

/*
 * Free the hash key
 *
 * \param  key [IN]        Hash table key
 *
 * \return void
 */
static void
PDC_Server_metadata_int_hash_key_free(void *key)
{
    FUNC_ENTER(NULL);

    key = (void *)PDC_free((uint32_t *)key);

    FUNC_LEAVE_VOID();
}

/*
 * Free metadata hash value
 *
 * \param  value [IN]        Hash table value
 *
 * \return void
 */
static void
PDC_Server_metadata_hash_value_free(void *value)
{
    FUNC_ENTER(NULL);

    pdc_metadata_t *           elt, *tmp;
    pdc_hash_table_entry_head *head;

    head = (pdc_hash_table_entry_head *)value;

    // Free bloom filter
    if (head->bloom != NULL) {
        BLOOM_FREE(head->bloom);
    }

    // Free metadata list
    if (is_restart_g == 0) {
        DL_FOREACH_SAFE(head->metadata, elt, tmp)
        {
            elt = (pdc_metadata_t *)PDC_free(elt);
        }
    }

    FUNC_LEAVE_VOID();
}

/*
 * Free container hash value
 *
 * \param  value [IN]        Hash table value
 *
 * \return void
 */
static void
PDC_Server_container_hash_value_free(void *value)
{
    FUNC_ENTER(NULL);

    pdc_cont_hash_table_entry_t *head = (pdc_cont_hash_table_entry_t *)value;
    if (head->obj_ids != NULL)
        head->obj_ids = (uint64_t *)PDC_free(head->obj_ids);

    FUNC_LEAVE_VOID();
}

/*
 * Init the PDC metadata structure
 *
 * \param  a [IN]        PDC metadata structure
 *
 * \return void
 */
void
PDC_Server_metadata_init(pdc_metadata_t *a)
{
    FUNC_ENTER(NULL);

    int i;

    a->user_id     = 0;
    a->time_step   = 0;
    a->app_name[0] = 0;
    a->obj_name[0] = 0;

    a->obj_id  = 0;
    a->cont_id = 0;
    a->ndim    = 0;
    for (i = 0; i < DIM_MAX; i++)
        a->dims[i] = 0;

    a->create_time        = 0;
    a->last_modified_time = 0;
    a->tags[0]            = 0;
    a->data_location[0]   = 0;

    a->region_lock_head    = NULL;
    a->region_map_head     = NULL;
    a->region_buf_map_head = NULL;
    a->prev                = NULL;
    a->next                = NULL;
    a->transform_state     = 0;
    memset(&a->current_state, 0, sizeof(struct _pdc_transform_state));

    FUNC_LEAVE_VOID();
}
// ^ hash table

/*
 * Concatenate the metadata's obj_name and time_step to one char array
 *
 * \param  metadata [IN]        PDC metadata structure pointer
 * \param  output   [OUT]       Concatenated char array pointer
 *
 * \return void
 */
static inline void
combine_obj_info_to_string(pdc_metadata_t *metadata, char *output)
{
    FUNC_ENTER(NULL);

    snprintf(output, TAG_LEN_MAX, "%s%d", metadata->obj_name, metadata->time_step);

    FUNC_LEAVE_VOID();
}

/*
 * Get the metadata with obj ID from the metadata list
 *
 * \param  mlist[IN]         Metadata list head
 * \param  obj_id[IN]        Object ID
 *
 * \return NULL if no match is found/pointer to the found metadata otherwise
 */
static pdc_metadata_t *
find_metadata_by_id_from_list(pdc_metadata_t *mlist, uint64_t obj_id)
{
    FUNC_ENTER(NULL);

    pdc_metadata_t *ret_value, *elt;

    ret_value = NULL;
    if (mlist == NULL)
        PGOTO_DONE(NULL);

    DL_FOREACH(mlist, elt)
    {
        if (elt->obj_id == obj_id)
            PGOTO_DONE(elt);
    }

done:
    FUNC_LEAVE(ret_value);
}

pdc_metadata_t *
find_metadata_by_id(uint64_t obj_id)
{
    FUNC_ENTER(NULL);

    pdc_metadata_t *           ret_value = NULL;
    pdc_hash_table_entry_head *head;
    pdc_metadata_t *           elt;
    HashTableIterator          hash_table_iter;
    HashTablePair              pair;
    int                        n_entry;

    if (metadata_hash_table_g != NULL) {
        // Since we only have the obj id, need to iterate the entire hash table
        n_entry = hash_table_num_entries(metadata_hash_table_g);
        hash_table_iterate(metadata_hash_table_g, &hash_table_iter);

        while (n_entry != 0 && hash_table_iter_has_more(&hash_table_iter)) {

            pair = hash_table_iter_next(&hash_table_iter);
            head = pair.value;
            // Now iterate the list under this entry
            DL_FOREACH(head->metadata, elt)
            {
                if (elt->obj_id == obj_id) {
                    return elt;
                }
            }
        }
    }
    else {
        LOG_WARNING("metadata_hash_table_g not initialized\n");
        PGOTO_DONE(ret_value);
    }

done:
    FUNC_LEAVE(ret_value);
}

pdc_metadata_t *
PDC_Server_get_obj_metadata(pdcid_t obj_id)
{
    FUNC_ENTER(NULL);

    pdc_metadata_t *ret_value = NULL;

    ret_value = find_metadata_by_id(obj_id);

    FUNC_LEAVE(ret_value);
}

int
PDC_Server_has_metadata(pdcid_t obj_id)
{
    FUNC_ENTER(NULL);

    if (obj_id / PDC_SERVER_ID_INTERVEL == (pdcid_t)pdc_server_rank_g + 1)
        FUNC_LEAVE(1);

    FUNC_LEAVE(0);
}

/*
 * Find if there is identical metadata exist in hash table
 *
 * \param  entry[IN]        Hash table entry of metadata
 * \param  a[IN]            Pointer to metadata to be checked against
 *
 * \return NULL if no match is found/pointer to the found metadata otherwise
 */
static pdc_metadata_t *
find_identical_metadata(pdc_hash_table_entry_head *entry, pdc_metadata_t *a)
{
    FUNC_ENTER(NULL);

    pdc_metadata_t *ret_value = NULL;
    BLOOM_TYPE_T *  bloom;
    int             bloom_check;
    char            combined_string[TAG_LEN_MAX];
    pdc_metadata_t *elt;

    // Use bloom filter to quick check if current metadata is in the list
    if (entry->bloom != NULL && a->user_id != 0 && a->app_name[0] != 0) {
        bloom = entry->bloom;
        combine_obj_info_to_string(a, combined_string);

#ifdef ENABLE_TIMING
        struct timeval pdc_timer_start;
        struct timeval pdc_timer_end;
        double         ht_total_sec;

        gettimeofday(&pdc_timer_start, 0);
#endif

        bloom_check = BLOOM_CHECK(bloom, combined_string, strlen(combined_string));

#ifdef ENABLE_TIMING
        gettimeofday(&pdc_timer_end, 0);
        ht_total_sec = PDC_get_elapsed_time_double(&pdc_timer_start, &pdc_timer_end);
#endif

#ifdef ENABLE_MULTITHREAD
        hg_thread_mutex_lock(&pdc_bloom_time_mutex_g);
#endif

#ifdef ENABLE_TIMING
        server_bloom_check_time_g += ht_total_sec;
#endif

#ifdef ENABLE_MULTITHREAD
        hg_thread_mutex_unlock(&pdc_bloom_time_mutex_g);
#endif

        n_bloom_total_g++;
        if (bloom_check == 0)
            PGOTO_DONE(NULL);
        else {
            // bloom filter says maybe, so need to check entire list
            n_bloom_maybe_g++;
            DL_FOREACH(entry->metadata, elt)
            {
                if (PDC_metadata_cmp(elt, a) == 0)
                    PGOTO_DONE(elt);
            }
        }
    }
    else {
        // Bloom has not been created
        DL_FOREACH(entry->metadata, elt)
        {
            if (PDC_metadata_cmp(elt, a) == 0)
                PGOTO_DONE(elt);
        }
    }

done:
    FUNC_LEAVE(ret_value);
}

/*
 * Allocate a new object ID
 *
 * \return 64-bit integer of object ID
 */
static uint64_t
PDC_Server_gen_obj_id()
{
    FUNC_ENTER(NULL);

    uint64_t ret_value;

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_lock(&gen_obj_id_mutex_g);
#endif

    ret_value = pdc_id_seq_g++;

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_unlock(&gen_obj_id_mutex_g);
#endif

    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_init_hash_table()
{
    FUNC_ENTER(NULL);

    perr_t ret_value = SUCCEED;

    // Metadata hash table
    metadata_hash_table_g = hash_table_new(PDC_Server_metadata_int_hash, PDC_Server_metadata_int_equal);
    if (metadata_hash_table_g == NULL)
        PGOTO_ERROR(FAIL, "metadata_hash_table_g init error, exit...");
    hash_table_register_free_functions(metadata_hash_table_g, PDC_Server_metadata_int_hash_key_free,
                                       PDC_Server_metadata_hash_value_free);

    // Container hash table
    container_hash_table_g = hash_table_new(PDC_Server_metadata_int_hash, PDC_Server_metadata_int_equal);
    if (container_hash_table_g == NULL)
        PGOTO_ERROR(FAIL, "metadata_hash_table_g init error, exit...");
    hash_table_register_free_functions(container_hash_table_g, PDC_Server_metadata_int_hash_key_free,
                                       PDC_Server_container_hash_value_free);

    is_hash_table_init_g = 1;

done:
    FUNC_LEAVE(ret_value);
}

/*
 * Remove a metadata from bloom filter
 *
 * \param  metadata[IN]     Metadata pointer of the remove target
 * \param  bloom[IN]        Bloom filter's pointer
 *
 * \return Non-negative on success/Negative on failure
 */
static perr_t
PDC_Server_remove_from_bloom(pdc_metadata_t *metadata, BLOOM_TYPE_T *bloom)
{
    FUNC_ENTER(NULL);

    perr_t ret_value = SUCCEED;

    if (bloom == NULL)
        PGOTO_ERROR(FAIL, "PDC_Server_remove_from_bloom pointer is NULL\n");

    char combined_string[TAG_LEN_MAX];
    combine_obj_info_to_string(metadata, combined_string);

    ret_value = BLOOM_REMOVE(bloom, combined_string, strlen(combined_string));
    if (ret_value != SUCCEED)
        PGOTO_ERROR(FAIL, "Rank [%d]: PDC_Server_remove_from_bloom() - error\n", pdc_server_rank_g);

done:
    FUNC_LEAVE(ret_value);
}

/*
 * Add a metadata to bloom filter
 *
 * \param  metadata[IN]     Metadata pointer of the target
 * \param  bloom[IN]        Bloom filter's pointer
 *
 * \return Non-negative on success/Negative on failure
 */
static perr_t
PDC_Server_add_to_bloom(pdc_metadata_t *metadata, BLOOM_TYPE_T *bloom)
{
    FUNC_ENTER(NULL);

    perr_t ret_value = SUCCEED;
    char   combined_string[TAG_LEN_MAX];

    if (bloom == NULL)
        PGOTO_ERROR(FAIL, "bloom was NULL");

    combine_obj_info_to_string(metadata, combined_string);

    ret_value = BLOOM_ADD(bloom, combined_string, strlen(combined_string));
    if (ret_value != SUCCEED)
        PGOTO_ERROR(FAIL, "Error with BLOOM_ADD");

done:
    FUNC_LEAVE(ret_value);
}

/*
 * Init a bloom filter
 *
 * \param  entry[IN]     Entry of the metadata hash table
 *
 * \return Non-negative on success/Negative on failure
 */
static perr_t
PDC_Server_bloom_init(pdc_hash_table_entry_head *entry)
{
    FUNC_ENTER(NULL);

    perr_t ret_value  = SUCCEED;
    int    capacity   = 500000;
    double error_rate = 0.05;

    // Init bloom filter
    n_bloom_maybe_g = 0;
    n_bloom_total_g = 0;

#ifdef ENABLE_TIMING
    // Timing
    struct timeval pdc_timer_start;
    struct timeval pdc_timer_end;
    double         ht_total_sec;

    gettimeofday(&pdc_timer_start, 0);
#endif

    entry->bloom = (BLOOM_TYPE_T *)BLOOM_NEW(capacity, error_rate);
    if (entry->bloom == NULL)
        PGOTO_ERROR(FAIL, "Could not create bloom filter");

#ifdef ENABLE_TIMING
    // Timing
    gettimeofday(&pdc_timer_end, 0);
    ht_total_sec = PDC_get_elapsed_time_double(&pdc_timer_start, &pdc_timer_end);

    server_bloom_init_time_g += ht_total_sec;
#endif

done:
    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_hash_table_list_insert(pdc_hash_table_entry_head *head, pdc_metadata_t *new)
{
    FUNC_ENTER(NULL);

    perr_t          ret_value = SUCCEED;
    pdc_metadata_t *elt;

    // add to bloom filter
    if (head->n_obj == CREATE_BLOOM_THRESHOLD) {
        PDC_Server_bloom_init(head);
        DL_FOREACH(head->metadata, elt)
        {
            PDC_Server_add_to_bloom(elt, head->bloom);
        }
        ret_value = PDC_Server_add_to_bloom(new, head->bloom);
        if (ret_value != SUCCEED)
            PGOTO_ERROR(FAIL, "Error add to bloom");
    }
    else if (head->n_obj >= CREATE_BLOOM_THRESHOLD || head->bloom != NULL) {
        ret_value = PDC_Server_add_to_bloom(new, head->bloom);
        if (ret_value != SUCCEED)
            PGOTO_ERROR(FAIL, "Error add to bloom\n");
    }

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_lock(&insert_hash_table_mutex_g);
#endif
    // Currently $metadata is unique, insert to linked list
    DL_APPEND(head->metadata, new);
    head->n_obj++;

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_unlock(&insert_hash_table_mutex_g);
#endif

done:
    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_hash_table_list_init(pdc_hash_table_entry_head *entry, uint32_t *hash_key)
{
    FUNC_ENTER(NULL);

    perr_t      ret_value = SUCCEED;
    hg_return_t ret;

#ifdef ENABLE_TIMING
    // Timing
    struct timeval pdc_timer_start;
    struct timeval pdc_timer_end;
    double         ht_total_sec;

    gettimeofday(&pdc_timer_start, 0);
#endif

    // Insert to hash table
    ret = hash_table_insert(metadata_hash_table_g, hash_key, entry);
    if (ret != 1)
        PGOTO_ERROR(FAIL, "PDC_Server_hash_table_list_init error with hash table insert");

#ifdef ENABLE_TIMING
    // Timing
    gettimeofday(&pdc_timer_end, 0);
    ht_total_sec = PDC_get_elapsed_time_double(&pdc_timer_start, &pdc_timer_end);

    server_hash_insert_time_g += ht_total_sec;
#endif

done:
    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_add_tag_metadata(metadata_add_tag_in_t *in, metadata_add_tag_out_t *out)
{
    FUNC_ENTER(NULL);

    perr_t    ret_value = SUCCEED;
    uint32_t *hash_key  = NULL;
#ifdef ENABLE_MULTITHREAD
    int unlocked = 0;
#endif

#ifdef ENABLE_TIMING
    // Timing
    struct timeval pdc_timer_start;
    struct timeval pdc_timer_end;
    double         ht_total_sec;

    gettimeofday(&pdc_timer_start, 0);
#endif

    hash_key = (uint32_t *)PDC_malloc(sizeof(uint32_t));
    if (hash_key == NULL)
        PGOTO_ERROR(FAIL, "Cannot allocate hash_key");
    total_mem_usage_g += sizeof(uint32_t);
    *hash_key       = in->hash_value;
    uint64_t obj_id = in->obj_id;

    pdc_hash_table_entry_head *lookup_value;

#ifdef ENABLE_MULTITHREAD
    // Obtain lock for hash table
    unlocked = 0;
    hg_thread_mutex_lock(&pdc_metadata_hash_table_mutex_g);
#endif

    if (metadata_hash_table_g != NULL) {
        // lookup
        lookup_value = hash_table_lookup(metadata_hash_table_g, hash_key);

        // Is this hash value exist in the Hash table?
        if (lookup_value != NULL) {
            // Check if there exist metadata identical to current one
            pdc_metadata_t *target;
            target = find_metadata_by_id_from_list(lookup_value->metadata, obj_id);
            if (target != NULL) {
                // Check and find valid add_tag fields
                // Currently user_id, obj_name are not supported to be updated in this way
                // obj_name change is done through client with delete and add operation.
                if (in->new_tag != NULL && in->new_tag[0] != 0 &&
                    !(in->new_tag[0] == ' ' && in->new_tag[1] == 0)) {
                    size_t tag_len    = strlen(target->tags);
                    size_t space_left = TAG_LEN_MAX - tag_len;

                    if (space_left <= 1) {
                        PGOTO_ERROR(FAIL, "Not enough space to append comma");
                    }

                    int written = snprintf(target->tags + tag_len, space_left, ",%s", in->new_tag);
                    if (written < 0 || (size_t)written >= space_left) {
                        PGOTO_ERROR(FAIL, "Not enough space in target->tags to append new_tag with snprintf");
                    }
                    out->ret = 1;
                }
                else
                    out->ret = FAIL;
            } // end if (target != NULL)
            else {
                // Object not found for deletion request
                LOG_ERROR("Add tag target not found \n");
                out->ret = -1;
            }

        } // end if lookup_value != NULL
        else {
            LOG_ERROR("Add tag target not found 2\n");
            out->ret = -1;
        }

    } // if (metadata_hash_table_g != NULL)
    else {
        out->ret = -1;
        PGOTO_ERROR(FAIL, "metadata_hash_table_g not initilized");
    }

    if (ret_value != SUCCEED)
        PGOTO_DONE(FAIL);

#ifdef ENABLE_MULTITHREAD
    // ^ Release hash table lock
    hg_thread_mutex_unlock(&pdc_metadata_hash_table_mutex_g);
    unlocked = 1;
#endif

#ifdef ENABLE_TIMING
    // Timing
    gettimeofday(&pdc_timer_end, 0);
    ht_total_sec = PDC_get_elapsed_time_double(&pdc_timer_start, &pdc_timer_end);
#endif

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_lock(&pdc_time_mutex_g);
#endif

#ifdef ENABLE_TIMING
    server_update_time_g += ht_total_sec;
#endif

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_unlock(&pdc_time_mutex_g);
#endif

done:
#ifdef ENABLE_MULTITHREAD
    if (unlocked == 0)
        hg_thread_mutex_unlock(&pdc_metadata_hash_table_mutex_g);
#endif
    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_update_metadata(metadata_update_in_t *in, metadata_update_out_t *out)
{
    FUNC_ENTER(NULL);

    perr_t                     ret_value = SUCCEED;
    uint64_t                   obj_id;
    pdc_hash_table_entry_head *lookup_value;
    uint32_t *                 hash_key = NULL;
    pdc_metadata_t *           target;

#ifdef ENABLE_TIMING
    // Timing
    struct timeval pdc_timer_start;
    struct timeval pdc_timer_end;
    double         ht_total_sec;

    gettimeofday(&pdc_timer_start, 0);
#endif

    hash_key = (uint32_t *)PDC_malloc(sizeof(uint32_t));
    if (hash_key == NULL)
        PGOTO_ERROR(FAIL, "Cannot allocate hash_key");
    total_mem_usage_g += sizeof(uint32_t);
    *hash_key = in->hash_value;
    obj_id    = in->obj_id;

#ifdef ENABLE_MULTITHREAD
    int unlocked = 0;
    // Obtain lock for hash table
    hg_thread_mutex_lock(&pdc_metadata_hash_table_mutex_g);
#endif

    if (metadata_hash_table_g != NULL) {
        // lookup
        lookup_value = hash_table_lookup(metadata_hash_table_g, hash_key);

        // Is this hash value exist in the Hash table?
        if (lookup_value != NULL) {
            // Check if there exist metadata identical to current one
            target = find_metadata_by_id_from_list(lookup_value->metadata, obj_id);
            if (target != NULL) {
                // Check and find valid update fields
                // Currently user_id, obj_name are not supported to be updated in this way
                // obj_name change is done through client with delete and add operation.
                if (in->new_metadata.time_step != -1)
                    target->time_step = in->new_metadata.time_step;
                if (in->new_metadata.app_name[0] != 0 &&
                    !(in->new_metadata.app_name[0] == ' ' && in->new_metadata.app_name[1] == 0))
                    strcpy(target->app_name, in->new_metadata.app_name);
                if (in->new_metadata.data_location[0] != 0 &&
                    !(in->new_metadata.data_location[0] == ' ' && in->new_metadata.data_location[1] == 0))
                    strcpy(target->data_location, in->new_metadata.data_location);
                if (in->new_metadata.tags[0] != 0 &&
                    !(in->new_metadata.tags[0] == ' ' && in->new_metadata.tags[1] == 0)) {
                    size_t tag_len    = strlen(target->tags);
                    size_t space_left = TAG_LEN_MAX - tag_len;

                    if (space_left <= 1) {
                        PGOTO_ERROR(FAIL, "Not enough space to append comma");
                    }

                    int written = snprintf(target->tags + tag_len, space_left, ",%s", in->new_metadata.tags);
                    if (written < 0 || (size_t)written >= space_left) {
                        PGOTO_ERROR(
                            FAIL,
                            "Not enough space in target->tags to append new_metadata.tags with snprintf");
                    }
                }
                if (in->new_metadata.current_state != 0) {
                    target->transform_state          = in->new_metadata.current_state;
                    target->current_state.dtype      = in->new_metadata.t_dtype;
                    target->current_state.ndim       = in->new_metadata.t_ndim;
                    target->current_state.dims[0]    = in->new_metadata.t_dims0;
                    target->current_state.dims[1]    = in->new_metadata.t_dims1;
                    target->current_state.dims[2]    = in->new_metadata.t_dims2;
                    target->current_state.dims[3]    = in->new_metadata.t_dims3;
                    target->current_state.meta_index = in->new_metadata.t_meta_index;
                }
                out->ret = 1;
            } // if (lookup_value != NULL)
            else {
                // Object not found for deletion request
                ret_value = -1;
                out->ret  = -1;
            }

        } // if lookup_value != NULL
        else {
            ret_value = -1;
            out->ret  = -1;
        }

    } // if (metadata_hash_table_g != NULL)
    else {
        out->ret = -1;
        PGOTO_ERROR(FAIL, "metadata_hash_table_g not initialized");
    }

#ifdef ENABLE_MULTITHREAD
    // ^ Release hash table lock
    hg_thread_mutex_unlock(&pdc_metadata_hash_table_mutex_g);
    unlocked = 1;
#endif

#ifdef ENABLE_TIMING
    // Timing
    gettimeofday(&pdc_timer_end, 0);
    ht_total_sec = PDC_get_elapsed_time_double(&pdc_timer_start, &pdc_timer_end);
#endif

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_lock(&pdc_time_mutex_g);
#endif

#ifdef ENABLE_TIMING
    server_update_time_g += ht_total_sec;
#endif

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_unlock(&pdc_time_mutex_g);
#endif

done:
#ifdef ENABLE_MULTITHREAD
    if (unlocked == 0)
        hg_thread_mutex_unlock(&pdc_metadata_hash_table_mutex_g);
#endif
    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_delete_metadata_by_id(metadata_delete_by_id_in_t *in, metadata_delete_by_id_out_t *out)
{
    FUNC_ENTER(NULL);

    perr_t            ret_value = FAIL;
    pdc_metadata_t *  elt;
    HashTableIterator hash_table_iter;
    HashTablePair     pair;
    uint64_t          target_obj_id;
    int               n_entry;

    out->ret = -1;

#ifdef ENABLE_TIMING
    // Timing
    struct timeval pdc_timer_start;
    struct timeval pdc_timer_end;
    double         ht_total_sec;

    gettimeofday(&pdc_timer_start, 0);
#endif

    target_obj_id = in->obj_id;

#ifdef ENABLE_MULTITHREAD
    // Obtain lock for hash table
    int unlocked = 0;
    hg_thread_mutex_lock(&pdc_metadata_hash_table_mutex_g);
#endif

    if (container_hash_table_g != NULL) {
        pdc_cont_hash_table_entry_t *cont_entry;

        // Since we only have the obj id, need to iterate the entire hash table
        n_entry = hash_table_num_entries(container_hash_table_g);
        hash_table_iterate(container_hash_table_g, &hash_table_iter);

        while (n_entry != 0 && hash_table_iter_has_more(&hash_table_iter)) {
            pair       = hash_table_iter_next(&hash_table_iter);
            cont_entry = pair.value;
            if (cont_entry == NULL)
                continue;

            if (cont_entry->cont_id == target_obj_id) {
                hash_table_remove(container_hash_table_g, pair.key);
                out->ret = 1;
                PGOTO_DONE(SUCCEED);
            }
        }
    }
    if (out->ret == -1 && metadata_hash_table_g != NULL) {
        // Since we only have the obj id, need to iterate the entire hash table
        pdc_hash_table_entry_head *head;

        n_entry = hash_table_num_entries(metadata_hash_table_g);
        hash_table_iterate(metadata_hash_table_g, &hash_table_iter);

        while (n_entry != 0 && hash_table_iter_has_more(&hash_table_iter)) {

            pair = hash_table_iter_next(&hash_table_iter);
            head = pair.value;
            // Now iterate the list under this entry
            DL_FOREACH(head->metadata, elt)
            {

                if (elt->obj_id == target_obj_id) {
                    // We found the delete target
                    // Check if there are more objects in this list
                    if (head->n_obj > 1) {
                        // Remove from bloom filter
                        if (head->bloom != NULL) {
                            PDC_Server_remove_from_bloom(elt, head->bloom);
                        }

                        // Remove from linked list
                        DL_DELETE(head->metadata, elt);
                        head->n_obj--;
                    }
                    else {
                        // This is the last item under the current entry, remove the hash entry
                        uint32_t hash_key = PDC_get_hash_by_name(elt->obj_name);
                        hash_table_remove(metadata_hash_table_g, &hash_key);
                    }
                    out->ret  = 1;
                    ret_value = SUCCEED;
                }
            } // DL_FOREACH
        }     // while
    }         // if (metadata_hash_table_g != NULL)
    else {
        out->ret = -1;
        PGOTO_ERROR(FAIL, "metadata_hash_table_g not initialized");
    }

done:
#ifdef ENABLE_MULTITHREAD
    // ^ Release hash table lock
    hg_thread_mutex_unlock(&pdc_metadata_hash_table_mutex_g);
    unlocked = 1;
#endif

#ifdef ENABLE_TIMING
    // Timing
    gettimeofday(&pdc_timer_end, 0);
    ht_total_sec = PDC_get_elapsed_time_double(&pdc_timer_start, &pdc_timer_end);
#endif

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_lock(&pdc_time_mutex_g);
#endif

#ifdef ENABLE_TIMING
    server_delete_time_g += ht_total_sec;
#endif

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_unlock(&pdc_time_mutex_g);
#endif

    // Decrement total metadata count
#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_lock(&n_metadata_mutex_g);
#endif
    n_metadata_g--;
#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_unlock(&n_metadata_mutex_g);
#endif

#ifdef ENABLE_MULTITHREAD
    if (unlocked == 0)
        hg_thread_mutex_unlock(&pdc_metadata_hash_table_mutex_g);
#endif

    FUNC_LEAVE(ret_value);
}

perr_t
PDC_delete_metadata_from_hash_table(metadata_delete_in_t *in, metadata_delete_out_t *out)
{
    FUNC_ENTER(NULL);

    perr_t          ret_value = SUCCEED;
    uint32_t *      hash_key  = NULL;
    pdc_metadata_t *target;

#ifdef ENABLE_TIMING
    // Timing
    struct timeval pdc_timer_start;
    struct timeval pdc_timer_end;
    double         ht_total_sec;

    gettimeofday(&pdc_timer_start, 0);
#endif

    hash_key = (uint32_t *)PDC_malloc(sizeof(uint32_t));
    if (hash_key == NULL)
        PGOTO_ERROR(FAIL, "Cannot allocate hash_key");
    total_mem_usage_g += sizeof(uint32_t);
    *hash_key = in->hash_value;

    pdc_hash_table_entry_head *lookup_value;
    pdc_metadata_t             metadata;
    strcpy(metadata.obj_name, in->obj_name);
    metadata.time_step   = in->time_step;
    metadata.app_name[0] = 0;
    metadata.user_id     = -1;
    metadata.obj_id      = 0;

#ifdef ENABLE_MULTITHREAD
    // Obtain lock for hash table
    int unlocked = 0;
    hg_thread_mutex_lock(&pdc_metadata_hash_table_mutex_g);
#endif

    if (metadata_hash_table_g != NULL) {
        // lookup
        lookup_value = hash_table_lookup(metadata_hash_table_g, hash_key);

        // Is this hash value exist in the Hash table?
        if (lookup_value != NULL) {
            // Check if there exist metadata identical to current one
            target = find_identical_metadata(lookup_value, &metadata);
            if (target != NULL) {
                if (lookup_value->n_obj > 1) {
                    // Remove from bloom filter
                    if (lookup_value->bloom != NULL) {
                        PDC_Server_remove_from_bloom(target, lookup_value->bloom);
                    }

                    // Remove from linked list
                    DL_DELETE(lookup_value->metadata, target);
                    lookup_value->n_obj--;
                }
                else {
                    // Remove from hash
                    hash_table_remove(metadata_hash_table_g, hash_key);
                }
                out->ret = 1;

            } // if (lookup_value != NULL)
            else {
                // Object not found for deletion request
                LOG_ERROR("Delete target not found\n");
                ret_value = -1;
                out->ret  = -1;
            }

        } // if lookup_value != NULL
        else {
            LOG_ERROR("Delete target not found\n");
            ret_value = -1;
            out->ret  = -1;
        }

    } // if (metadata_hash_table_g != NULL)
    else {
        out->ret = -1;
        PGOTO_ERROR(FAIL, "metadata_hash_table_g not initialized");
    }

#ifdef ENABLE_MULTITHREAD
    // ^ Release hash table lock
    hg_thread_mutex_unlock(&pdc_metadata_hash_table_mutex_g);
    unlocked = 1;
#endif

#ifdef ENABLE_TIMING
    // Timing
    gettimeofday(&pdc_timer_end, 0);
    ht_total_sec = PDC_get_elapsed_time_double(&pdc_timer_start, &pdc_timer_end);
#endif

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_lock(&pdc_time_mutex_g);
#endif

#ifdef ENABLE_TIMING
    server_delete_time_g += ht_total_sec;
#endif

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_unlock(&pdc_time_mutex_g);
#endif
    // Decrement total metadata count
#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_lock(&n_metadata_mutex_g);
#endif
    n_metadata_g--;
#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_unlock(&n_metadata_mutex_g);
#endif

done:
#ifdef ENABLE_MULTITHREAD
    if (unlocked == 0)
        hg_thread_mutex_unlock(&pdc_metadata_hash_table_mutex_g);
#endif

    FUNC_LEAVE(ret_value);
}

perr_t
PDC_insert_metadata_to_hash_table(gen_obj_id_in_t *in, gen_obj_id_out_t *out)
{
    FUNC_ENTER(NULL);

    perr_t          ret_value = SUCCEED;
    pdc_metadata_t *metadata;
    uint32_t *      hash_key, i;
    int             unlocked = 0;

    // DEBUG
    int debug_flag = 0;

#ifdef ENABLE_TIMING
    // Timing
    struct timeval pdc_timer_start;
    struct timeval pdc_timer_end;
    double         ht_total_sec;

    gettimeofday(&pdc_timer_start, 0);
#endif

    metadata = (pdc_metadata_t *)PDC_malloc(sizeof(pdc_metadata_t));
    if (metadata == NULL)
        PGOTO_ERROR(FAIL, "Cannot allocate pdc_metadata_t");

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_lock(&total_mem_usage_mutex_g);
#endif
    total_mem_usage_g += sizeof(pdc_metadata_t);
#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_unlock(&total_mem_usage_mutex_g);
#endif

    PDC_metadata_init(metadata);
    metadata->cont_id          = in->data.cont_id;
    metadata->data_type        = in->data_type;
    metadata->user_id          = in->data.user_id;
    metadata->data_server_id   = in->data.data_server_id;
    metadata->region_partition = in->data.region_partition;
    metadata->consistency      = in->data.consistency;
    metadata->time_step        = in->data.time_step;
    metadata->ndim             = in->data.ndim;
    metadata->dims[0]          = in->data.dims0;
    metadata->dims[1]          = in->data.dims1;
    metadata->dims[2]          = in->data.dims2;
    metadata->dims[3]          = in->data.dims3;
    for (i = metadata->ndim; i < DIM_MAX; i++)
        metadata->dims[i] = 0;

    strcpy(metadata->obj_name, in->data.obj_name);
    strcpy(metadata->app_name, in->data.app_name);
    strcpy(metadata->tags, in->data.tags);
    strcpy(metadata->data_location, in->data.data_location);

    hash_key = (uint32_t *)PDC_malloc(sizeof(uint32_t));
    if (hash_key == NULL)
        PGOTO_ERROR(FAIL, "Cannot allocate hash_key");
    total_mem_usage_g += sizeof(uint32_t);
    *hash_key = in->hash_value;

    pdc_hash_table_entry_head *lookup_value;
    pdc_metadata_t *           found_identical;

    if (debug_flag == 1)
        LOG_DEBUG("checking hash table with key=%d\n", *hash_key);

#ifdef ENABLE_MULTITHREAD
    // Obtain lock for hash table
    hg_thread_mutex_lock(&pdc_metadata_hash_table_mutex_g);
#endif
    if (metadata_hash_table_g != NULL) {
        // lookup
        lookup_value = hash_table_lookup(metadata_hash_table_g, hash_key);

        // Is this hash value exist in the Hash table?
        if (lookup_value != NULL) {
            if (debug_flag == 1)
                LOG_DEBUG("lookup_value not NULL\n");
            // Check if there exist metadata identical to current one
            found_identical = find_identical_metadata(lookup_value, metadata);
            if (found_identical != NULL) {
                out->obj_id = 0;
                // Log before freeing: the format string takes both the rank
                // and the name, and metadata->obj_name would otherwise be a
                // use-after-free once PDC_free() runs.
                LOG_ERROR("Rank [%d]: Found identical metadata with name %s", pdc_server_rank_g,
                          metadata->obj_name);
                LOG_JUST_PRINT("\n");
                metadata = (pdc_metadata_t *)PDC_free(metadata);
                PGOTO_DONE(FAIL);
            }
            else {
                PDC_Server_hash_table_list_insert(lookup_value, metadata);
            }
        }
        else {
            // First entry for current hasy_key, init linked list, and insert to hash table
            if (debug_flag == 1)
                LOG_DEBUG("lookup_value is NULL! Init linked list\n");

            pdc_hash_table_entry_head *entry =
                (pdc_hash_table_entry_head *)PDC_malloc(sizeof(pdc_hash_table_entry_head));
            entry->bloom    = NULL;
            entry->metadata = NULL;
            entry->n_obj    = 0;
            total_mem_usage_g += sizeof(pdc_hash_table_entry_head);

            PDC_Server_hash_table_list_init(entry, hash_key);
            PDC_Server_hash_table_list_insert(entry, metadata);
        }
    }
    else
        PGOTO_ERROR(FAIL, "metadata_hash_table_g not initialized");

    // Generate object id (uint64_t)
    metadata->obj_id = PDC_Server_gen_obj_id();

#ifdef ENABLE_MULTITHREAD
    // ^ Release hash table lock
    hg_thread_mutex_unlock(&pdc_metadata_hash_table_mutex_g);
    unlocked = 1;
#endif

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_lock(&n_metadata_mutex_g);
#endif
    n_metadata_g++;
#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_unlock(&n_metadata_mutex_g);
#endif

    // Fill $out structure for returning the generated obj_id to client
    out->obj_id = metadata->obj_id;

#ifdef ENABLE_TIMING
    // Timing
    gettimeofday(&pdc_timer_end, 0);
    ht_total_sec = PDC_get_elapsed_time_double(&pdc_timer_start, &pdc_timer_end);
#endif

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_lock(&pdc_time_mutex_g);
#endif

#ifdef ENABLE_TIMING
    server_insert_time_g += ht_total_sec;
#endif

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_unlock(&pdc_time_mutex_g);
#endif

done:
#ifdef ENABLE_MULTITHREAD
    if (unlocked == 0)
        hg_thread_mutex_unlock(&pdc_metadata_hash_table_mutex_g);
#endif

    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_print_all_metadata()
{
    FUNC_ENTER(NULL);

    perr_t                     ret_value = SUCCEED;
    HashTableIterator          hash_table_iter;
    pdc_metadata_t *           elt;
    pdc_hash_table_entry_head *head;
    HashTablePair              pair;

    hash_table_iterate(metadata_hash_table_g, &hash_table_iter);
    while (hash_table_iter_has_more(&hash_table_iter)) {
        pair = hash_table_iter_next(&hash_table_iter);
        head = pair.value;
        DL_FOREACH(head->metadata, elt)
        {
            PDC_print_metadata(elt);
        }
    }

    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_print_all_containers()
{
    FUNC_ENTER(NULL);

    int                          i;
    perr_t                       ret_value = SUCCEED;
    HashTableIterator            hash_table_iter;
    pdc_cont_hash_table_entry_t *cont_entry = NULL;
    HashTablePair                pair;

    hash_table_iterate(container_hash_table_g, &hash_table_iter);
    while (hash_table_iter_has_more(&hash_table_iter)) {
        pair       = hash_table_iter_next(&hash_table_iter);
        cont_entry = pair.value;
        LOG_JUST_PRINT("Container [%s]:", cont_entry->cont_name);
        for (i = 0; i < cont_entry->n_obj; i++) {
            if (cont_entry->obj_ids[i] != 0) {
                LOG_JUST_PRINT("%" PRIu64 ", ", cont_entry->obj_ids[i]);
            }
        }
        LOG_JUST_PRINT("\n");
    }

    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_metadata_duplicate_check()
{
    FUNC_ENTER(NULL);

    perr_t                     ret_value = SUCCEED;
    HashTableIterator          hash_table_iter;
    HashTablePair              pair;
    int                        n_entry, count = 0;
    int                        all_maybe, all_total, all_entry;
    int                        has_dup_obj = 0;
    int                        all_dup_obj = 0;
    pdc_metadata_t *           elt, *elt_next;
    pdc_hash_table_entry_head *head;

    n_entry = hash_table_num_entries(metadata_hash_table_g);

#ifdef ENABLE_MPI
    MPI_Reduce(&n_bloom_maybe_g, &all_maybe, 1, MPI_INT, MPI_SUM, 0, MPI_COMM_WORLD);
    MPI_Reduce(&n_bloom_total_g, &all_total, 1, MPI_INT, MPI_SUM, 0, MPI_COMM_WORLD);
    MPI_Reduce(&n_entry, &all_entry, 1, MPI_INT, MPI_SUM, 0, MPI_COMM_WORLD);
#else
    all_maybe   = n_bloom_maybe_g;
    all_total   = n_bloom_total_g;
    all_entry   = n_entry;
#endif

    if (pdc_server_rank_g == 0) {
        LOG_INFO("Bloom filter says maybe %d times out of %d\n", all_maybe, all_total);
        LOG_INFO("Metadata duplicate check with %d hash entries\n", all_entry);
    }

    hash_table_iterate(metadata_hash_table_g, &hash_table_iter);

    while (n_entry != 0 && hash_table_iter_has_more(&hash_table_iter)) {
        pair = hash_table_iter_next(&hash_table_iter);
        head = pair.value;
        DL_SORT(head->metadata, PDC_metadata_cmp);
        // With sorted list, just compare each one with its next
        DL_FOREACH(head->metadata, elt)
        {
            elt_next = elt->next;
            if (elt_next != NULL) {
                if (PDC_metadata_cmp(elt, elt_next) == 0) {
                    has_dup_obj = 1;
                    PGOTO_DONE(FAIL);
                }
            }
        }
        count++;
    }

done:
#ifdef ENABLE_MPI
    MPI_Reduce(&has_dup_obj, &all_dup_obj, 1, MPI_INT, MPI_SUM, 0, MPI_COMM_WORLD);
#else
    all_dup_obj = has_dup_obj;
#endif
    if (pdc_server_rank_g == 0) {
        if (all_dup_obj > 0) {
            LOG_INFO("  ...Found duplicates\n");
        }
        else {
            LOG_INFO("  ...No duplicates found\n");
        }
    }

    FUNC_LEAVE(ret_value);
}

/*
 * Check if the metadata satisfies the constraint received from client
 *
 * \param  metadata[IN]       Metadata pointer
 * \param  constraints[IN]    Constraints received from client
 *
 * \return 1 if the metadata satisfies the constratins/-1 otherwise
 */
static int
is_metadata_satisfy_constraint(pdc_metadata_t *metadata, metadata_query_transfer_in_t *constraints)
{
    FUNC_ENTER(NULL);

    int ret_value = 1;

    if (constraints->user_id > 0 && constraints->user_id != metadata->user_id)
        PGOTO_DONE(-1);
    if (strcmp(constraints->app_name, " ") != 0 && strcmp(metadata->app_name, constraints->app_name) != 0)
        PGOTO_DONE(-1);
    if (strcmp(constraints->obj_name, " ") != 0 && strcmp(metadata->obj_name, constraints->obj_name) != 0)
        PGOTO_DONE(-1);
    if (constraints->time_step_from > 0 && constraints->time_step_to > 0 &&
        (metadata->time_step < constraints->time_step_from ||
         metadata->time_step > constraints->time_step_to)) {
        PGOTO_DONE(-1);
    }
    if (constraints->ndim > 0 && metadata->ndim != constraints->ndim)
        PGOTO_DONE(-1);
    // TODO: Currently only supports searching with one tag
    if (strcmp(constraints->tags, " ") != 0 && strstr(metadata->tags, constraints->tags) == NULL)
        PGOTO_DONE(-1);

done:
    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_get_partial_query_result(metadata_query_transfer_in_t *in, uint32_t *n_meta, void ***buf_ptrs)
{
    FUNC_ENTER(NULL);

    perr_t                     ret_value = SUCCEED;
    uint32_t                   i;
    uint32_t                   n_buf, iter = 0;
    pdc_hash_table_entry_head *head;
    pdc_metadata_t *           elt;
    HashTableIterator          hash_table_iter;
    int                        n_entry;
    HashTablePair              pair;

    // n_buf = n_metadata_g + 1 for potential padding array
    n_buf     = n_metadata_g + 1;
    *buf_ptrs = (void **)PDC_calloc(n_buf, sizeof(void *));
    for (i = 0; i < n_buf; i++) {
        (*buf_ptrs)[i] = (void *)PDC_calloc(1, sizeof(void *));
    }
    // TODO: free buf_ptrs
    if (metadata_hash_table_g != NULL) {
        n_entry = hash_table_num_entries(metadata_hash_table_g);
        hash_table_iterate(metadata_hash_table_g, &hash_table_iter);

        while (n_entry != 0 && hash_table_iter_has_more(&hash_table_iter)) {
            pair = hash_table_iter_next(&hash_table_iter);
            head = pair.value;
            DL_FOREACH(head->metadata, elt)
            {
                // List all objects, no need to check other constraints
                if (in->is_list_all == 1) {
                    (*buf_ptrs)[iter++] = elt;
                }
                // check if current metadata matches search constraint
                else if (is_metadata_satisfy_constraint(elt, in) == 1) {
                    (*buf_ptrs)[iter++] = elt;
                }
            }
        }
        *n_meta = iter;
    } // if (metadata_hash_table_g != NULL)
    else
        PGOTO_ERROR(FAIL, "metadata_hash_table_g not initialized");

done:
    FUNC_LEAVE(ret_value);
}

void
num_query_action_someta(void *cond_exact, void *cond_lo, void *cond_hi, int lo_inclusive, int hi_inclusive,
                        pdc_c_var_type_t num_type, void *input, void **out, uint64_t *out_len)
{
    FUNC_ENTER(NULL);

    void *               input_val  = ((pdc_kvtag_t *)input)->value;
    size_t               input_size = ((pdc_kvtag_t *)input)->size;
    libhl_cmp_callback_t cmp_func   = LIBHL_CMP_CB(num_type);
    *out_len                        = 1;
    *out                            = PDC_calloc(1, sizeof(uint64_t));
    pbool_t ret_value               = FALSE;
    if (cond_exact != NULL) { // Exact
        ret_value = cmp_func(input_val, input_size, cond_exact, get_size_by_dtype(num_type)) == 0;
    }
    else if (cond_lo == NULL && cond_hi != NULL) { // less than
        ret_value = (hi_inclusive)
                        ? cmp_func(input_val, input_size, cond_hi, get_size_by_dtype(num_type)) <= 0
                        : cmp_func(input_val, input_size, cond_hi, get_size_by_dtype(num_type)) < 0;
    }
    else if (cond_lo != NULL && cond_hi == NULL) { // greater than
        ret_value = (lo_inclusive)
                        ? cmp_func(input_val, input_size, cond_lo, get_size_by_dtype(num_type)) >= 0
                        : cmp_func(input_val, input_size, cond_lo, get_size_by_dtype(num_type)) > 0;
    }
    else if (cond_lo != NULL && cond_hi != NULL) { // between
        pbool_t lo_rst = (lo_inclusive)
                             ? cmp_func(input_val, input_size, cond_lo, get_size_by_dtype(num_type)) >= 0
                             : cmp_func(input_val, input_size, cond_lo, get_size_by_dtype(num_type)) > 0;
        pbool_t hi_rst = (hi_inclusive)
                             ? cmp_func(input_val, input_size, cond_hi, get_size_by_dtype(num_type)) <= 0
                             : cmp_func(input_val, input_size, cond_hi, get_size_by_dtype(num_type)) < 0;
        ret_value = lo_rst && hi_rst;
    }
    else {
    }
    *((uint64_t *)(*out)) = (uint64_t)ret_value;

    FUNC_LEAVE_VOID();
}

num_query_action_collection_t soMetaNumQueryActions = {num_query_action_someta, num_query_action_someta,
                                                       num_query_action_someta, num_query_action_someta};

pbool_t
_is_matching_kvtag(pdc_kvtag_t *in, pdc_kvtag_t *kvtag)
{
    FUNC_ENTER(NULL);

    pbool_t ret_value = TRUE;
    // match attribute name
    if (!simple_matches(kvtag->name, in->name)) {
        FUNC_LEAVE(FALSE);
    }

    // test attribute type
    if (in->type != kvtag->type) {
        FUNC_LEAVE(FALSE);
    }
    if (in->type == (int8_t)PDC_STRING) {
        char *pattern = (char *)in->value;
        if (!simple_matches(kvtag->value, pattern)) {
            FUNC_LEAVE(FALSE);
        }
    }
    else { // FIXME: for all numeric types, we use memcmp to compare, for exact value query, but we also
           // have to support range query.
        uint64_t *out;
        uint64_t  out_len;
        parse_and_run_number_value_query(in->value, in->type, &soMetaNumQueryActions, kvtag, &out_len,
                                         (void **)&out);
        return (pbool_t)out[0];
        // if (memcmp(in->value, kvtag->value, in->size) != 0)
        //     return FALSE;
    }

    FUNC_LEAVE(ret_value);
}

#ifdef ENABLE_SQLITE3
static int
sqlite_query_kvtag_callback(void *data, int argc, char **argv, char **colName)
{
    FUNC_ENTER(NULL);

    pdc_sqlite3_query_t *query_data = (pdc_sqlite3_query_t *)data;

    if (NULL != argv[0]) {
        pdcid_t id = strtoull(argv[0], NULL, 10);
        if (query_data->nobj >= query_data->nalloc) {
            query_data->nalloc *= 2;
            *query_data->obj_ids = PDC_realloc(*query_data->obj_ids, query_data->nalloc * sizeof(uint64_t));
        }
        (*query_data->obj_ids)[query_data->nobj] = id;
        query_data->nobj += 1;
    }
    else {
        LOG_INFO("SQLite3 found nothing\n");
        FUNC_LEAVE(0);
    }

    FUNC_LEAVE(0);
}
#endif

static perr_t
PDC_Server_query_kvtag_rocksdb(pdc_kvtag_t *in, uint32_t *n_meta, uint64_t **obj_ids, uint64_t alloc_size)
{
    FUNC_ENTER(NULL);

    perr_t ret_value = SUCCEED;
#ifdef ENABLE_ROCKSDB
    const char *rocksdb_key;
    pdc_kvtag_t tmp;
    uint64_t    obj_id;
    char        name[TAG_LEN_MAX];
    size_t      len;
    uint32_t    iter = 0;

    rocksdb_readoptions_t *readoptions  = rocksdb_readoptions_create();
    rocksdb_iterator_t *   rocksdb_iter = rocksdb_create_iterator(rocksdb_g, readoptions);
    rocksdb_iter_seek_to_first(rocksdb_iter);

    // Iterate over all rocksdb kv
    while (rocksdb_iter_valid(rocksdb_iter)) {
        rocksdb_key = rocksdb_iter_key(rocksdb_iter, &len);
        /* sprintf(rocksdb_key, "%lu`%s", obj_id, in->kvtag.name); */
        sscanf(rocksdb_key, "%lu`%s", &obj_id, name);
        tmp.name  = name;
        tmp.value = (void *)rocksdb_iter_value(rocksdb_iter, &len);
        tmp.size  = len;
        tmp.type  = in->type;

        if (_is_matching_kvtag(in, &tmp) == TRUE) {
            if (iter >= alloc_size) {
                alloc_size *= 2;
                *obj_ids = (void *)PDC_realloc(*obj_ids, alloc_size * sizeof(uint64_t));
            }
            (*obj_ids)[iter++] = obj_id;
        }

        rocksdb_iter_next(rocksdb_iter);
    }

    *n_meta = iter;
    // Debug

    if (rocksdb_iter)
        rocksdb_iter_destroy(rocksdb_iter);
#else
    LOG_ERROR("Enabled rocksdb but PDC is not compiled with it\n");
    ret_value = FAIL;
#endif

    FUNC_LEAVE(ret_value);
}

static perr_t
PDC_Server_query_kvtag_sqlite(pdc_kvtag_t *in, uint32_t *n_meta, uint64_t **obj_ids, uint64_t alloc_size)
{
    FUNC_ENTER(NULL);

    perr_t ret_value = SUCCEED;
#ifdef ENABLE_SQLITE3
    char                sql[TAG_LEN_MAX];
    char *              errMessage = NULL;
    char *              tmp_value, *tmp_name, *current_pos;
    pdc_sqlite3_query_t query_data;

    // Check if there is * in tag name
    if (NULL == strstr(in->name, "*")) {
        // exact name match
        if (in->type == PDC_STRING) {
            // valut type is string
            if (NULL == strstr((char *)in->value, "*")) {
                // exact name and value string match
                sprintf(sql, "SELECT objid FROM objects WHERE name = \'%s\' AND value_text = \'%s\';",
                        in->name, (char *)in->value);
            }
            else {
                // value has * in it
                tmp_value = strdup((char *)in->value);
                // replace * with % for sqlite3
                current_pos = strchr(tmp_value, '*');
                while (current_pos) {
                    *current_pos = '%';
                    current_pos  = strchr(current_pos, '*');
                }

                sprintf(sql, "SELECT objid FROM objects WHERE name = \'%s\' AND value_text LIKE \'%s\';",
                        in->name, tmp_value);
                if (tmp_value)
                    tmp_value = (char *)PDC_free(tmp_value);
            }
        }
        else {
            // Only check name for non string value type
            sprintf(sql, "SELECT objid FROM objects WHERE name = \'%s\';", in->name);
        }
    }
    else {
        tmp_name = strdup(in->name);
        // replace * with % for sqlite3
        current_pos = strchr(tmp_name, '*');
        while (current_pos) {
            *current_pos = '%';
            current_pos  = strchr(current_pos, '*');
        }

        sprintf(sql, "SELECT objid FROM objects WHERE name LIKE \'%s\';", tmp_name);

        if (in->type == PDC_STRING) {
            // valut type is string
            if (NULL == strstr((char *)in->value, "*")) {
                // exact name and value string match
                sprintf(sql, "SELECT objid FROM objects WHERE name LIKE \'%s\' AND value_text = \'%s\';",
                        tmp_name, (char *)in->value);
            }
            else {
                // value has * in it
                tmp_value = strdup((char *)in->value);
                // replace * with % for sqlite3
                current_pos = strchr(tmp_value, '*');
                while (current_pos) {
                    *current_pos = '%';
                    current_pos  = strchr(current_pos, '*');
                }

                sprintf(sql, "SELECT objid FROM objects WHERE name LIKE \'%s\' AND value_text LIKE \'%s\';",
                        tmp_name, tmp_value);
                if (tmp_value)
                    tmp_value = (char *)PDC_free(tmp_value);
            }
        }
        else {
            // Only check name for non string value type
            sprintf(sql, "SELECT objid FROM objects WHERE name LIKE \'%s\';", tmp_name);
        }

        if (tmp_name)
            tmp_name = (char *)PDC_free(tmp_name);
    }

    query_data.nobj    = 0;
    query_data.nalloc  = alloc_size;
    query_data.obj_ids = obj_ids;

    // Construct a SQL query
    sqlite3_exec(sqlite3_db_g, sql, sqlite_query_kvtag_callback, &query_data, &errMessage);
    if (errMessage)
        LOG_ERROR("Error from SQLite %s\n", errMessage);

    *n_meta = query_data.nobj;
#else
    LOG_ERROR("Enabled SQLite3 but PDC is not compiled with it\n");
    ret_value = FAIL;
#endif

    FUNC_LEAVE(ret_value);
}

static perr_t
PDC_Server_query_kvtag_someta(pdc_kvtag_t *in, uint32_t *n_meta, uint64_t **obj_ids, uint64_t alloc_size)
{
    FUNC_ENTER(NULL);

    perr_t                     ret_value = SUCCEED;
    uint32_t                   iter      = 0;
    pdc_hash_table_entry_head *head;
    pdc_metadata_t *           elt;
    pdc_kvtag_list_t *         kvtag_list_elt;
    HashTableIterator          hash_table_iter;
    int                        n_entry, is_name_match, is_value_match;
    HashTablePair              pair;

    if (metadata_hash_table_g != NULL) {

        n_entry = hash_table_num_entries(metadata_hash_table_g);
        hash_table_iterate(metadata_hash_table_g, &hash_table_iter);

        while (n_entry != 0 && hash_table_iter_has_more(&hash_table_iter)) {
            pair = hash_table_iter_next(&hash_table_iter);
            head = pair.value;
            DL_FOREACH(head->metadata, elt)
            {
#ifdef PDC_DEBUG_OUTPUT
                LOG_DEBUG("Matching kvtag [\"%s\":\"%s\"] of object %s on condition in->key: "
                          "%s, in->value: %s ",
                          (char *)kvtag_list_elt->kvtag->name, (char *)kvtag_list_elt->kvtag->value,
                          elt->obj_name, in->name, in->value);
#endif
                DL_FOREACH(elt->kvtag_list_head, kvtag_list_elt)
                {
                    if (_is_matching_kvtag(in, kvtag_list_elt->kvtag) == TRUE) {
#ifdef PDC_DEBUG_OUTPUT
                        LOG_JUST_PRINT("[Found]\n");
#endif
                        if (iter >= alloc_size) {
                            alloc_size *= 2;
                            *obj_ids = (void *)PDC_realloc(*obj_ids, alloc_size * sizeof(uint64_t));
                        }
                        (*obj_ids)[iter++] = elt->obj_id;
                        // break; // FIXME: shall we break here? or continue to check other kvtags?
                    }
                    else {
#ifdef PDC_DEBUG_OUTPUT
                        LOG_JUST_PRINT("[NOT FOUND]\n");
#endif
                    }
                } // End for each kvtag in list
            }     // End for each metadata from hash table entry
        }         // End looping metadata hash table
        *n_meta = iter;
#ifdef PDC_DEBUG_OUTPUT
        LOG_DEBUG("Found %d objids\n", iter);
#endif
    }
    else {
        LOG_ERROR("metadata_hash_table_g not initialized\n");
        ret_value = FAIL;
    }

    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_get_kvtag_query_result(pdc_kvtag_t *in /*FIXME: query input should be string-based*/,
                                  uint32_t *n_meta, uint64_t **obj_ids)
{
    FUNC_ENTER(NULL);

    perr_t   ret_value  = SUCCEED;
    uint32_t alloc_size = 128;

    *n_meta  = 0;
    *obj_ids = (void *)PDC_calloc(alloc_size, sizeof(uint64_t));

    char *v_query = (char *)in->value;
    LOG_INFO("Before stripQuotes: Querying kvtag with key [%s], value [%s]\n", in->name, (char *)in->value);
    if (is_string_query(v_query)) {
        in->value = stripQuotes(v_query);
        in->type  = PDC_STRING;
    }

    LOG_INFO("After stripQuotes: Querying kvtag with key [%s], value [%s]\n", in->name, (char *)in->value);

    if (use_rocksdb_g == 1) {
        ret_value = PDC_Server_query_kvtag_rocksdb(in, n_meta, obj_ids, alloc_size);
        if (ret_value != SUCCEED)
            PGOTO_ERROR(FAIL, "Error with PDC_Server_query_kvtag_rocksdb");
    }
    else if (use_sqlite3_g) {
        ret_value = PDC_Server_query_kvtag_sqlite(in, n_meta, obj_ids, alloc_size);
        if (ret_value != SUCCEED)
            PGOTO_ERROR(FAIL, "Error with PDC_Server_query_kvtag_sqlite");
    } // End if SQLite3
    else {
        // SoMeta backend
        ret_value = PDC_Server_query_kvtag_someta(in, n_meta, obj_ids, alloc_size);
        if (ret_value != SUCCEED)
            PGOTO_ERROR(FAIL, "Error with PDC_Server_query_kvtag_someta");
    }

done:
    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_search_with_name_timestep(const char *obj_name, uint32_t hash_key, uint32_t ts,
                                     pdc_metadata_t **out)
{
    FUNC_ENTER(NULL);

    perr_t                     ret_value = SUCCEED;
    pdc_hash_table_entry_head *lookup_value;
    pdc_metadata_t             metadata;
    const char *               name;

    *out = NULL;

    // Set up a metadata struct to query
    PDC_Server_metadata_init(&metadata);

    name = obj_name;

    strcpy(metadata.obj_name, name);
    metadata.time_step = ts;

    if (metadata_hash_table_g != NULL) {
        // lookup
        lookup_value = hash_table_lookup(metadata_hash_table_g, &hash_key);

        // Is this hash value exist in the Hash table?
        if (lookup_value != NULL) {
            *out = find_identical_metadata(lookup_value, &metadata);
            if (*out == NULL)
                PGOTO_DONE(FAIL);
        }
        else {
            *out = NULL;
        }
    }
    else
        PGOTO_ERROR(FAIL, "metadata_hash_table_g not initialized");

    if (*out == NULL)
        PGOTO_ERROR(FAIL, "Queried object with name [%s] not found", name);

done:
    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_search_with_name_hash(const char *obj_name, uint32_t hash_key, pdc_metadata_t **out)
{
    FUNC_ENTER(NULL);

    perr_t                     ret_value = SUCCEED;
    pdc_hash_table_entry_head *lookup_value;
    pdc_metadata_t             metadata;
    const char *               name;

    *out = NULL;

    // Set up a metadata struct to query
    PDC_Server_metadata_init(&metadata);

    name = obj_name;

    strcpy(metadata.obj_name, name);
    // TODO: currently PDC_Client_query_metadata_name_timestep is not taking timestep for querying
    metadata.time_step = 0;

    if (metadata_hash_table_g != NULL) {
        // lookup
        lookup_value = hash_table_lookup(metadata_hash_table_g, &hash_key);

        // Is this hash value exist in the Hash table?
        if (lookup_value != NULL) {
            *out = find_identical_metadata(lookup_value, &metadata);
            if (*out == NULL)
                PGOTO_DONE(FAIL);
        }
        else {
            *out = NULL;
        }
    }
    else
        PGOTO_ERROR(FAIL, "metadata_hash_table_g not initialized");

    if (*out == NULL)
        PGOTO_ERROR(FAIL, "Queried object with name [%s] not found", name);

done:
    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_get_local_metadata_by_id(uint64_t obj_id, pdc_metadata_t **res_meta_ptr)
{
    FUNC_ENTER(NULL);

    perr_t ret_value = SUCCEED;

    pdc_hash_table_entry_head *head;
    pdc_metadata_t *           elt;
    HashTableIterator          hash_table_iter;
    int                        n_entry;
    HashTablePair              pair;

    *res_meta_ptr = NULL;

    if (metadata_hash_table_g != NULL) {
        // Since we only have the obj id, need to iterate the entire hash table
        n_entry = hash_table_num_entries(metadata_hash_table_g);
        hash_table_iterate(metadata_hash_table_g, &hash_table_iter);

        while (n_entry != 0 && hash_table_iter_has_more(&hash_table_iter)) {
            pair = hash_table_iter_next(&hash_table_iter);
            head = pair.value;
            // Now iterate the list under this entry
            DL_FOREACH(head->metadata, elt)
            {
                if (elt->obj_id == obj_id) {
                    *res_meta_ptr = elt;
                    PGOTO_DONE(ret_value);
                }
            }
        }
    }
    else {
        *res_meta_ptr = NULL;
        PGOTO_ERROR(FAIL, "metadata_hash_table_g not initialized");
    }

done:
    FUNC_LEAVE(ret_value);
}

/*
 * Callback function for get the metadata by ID
 *
 * \param  callback_info[IN]     Mercury callback info
 *
 * \return Non-negative on success/Negative on failure
 */
static hg_return_t
PDC_Server_get_metadata_by_id_cb(const struct hg_cb_info *callback_info)
{
    FUNC_ENTER(NULL);

    hg_return_t                ret_value;
    hg_handle_t                handle;
    pdc_metadata_t *           meta = NULL;
    get_metadata_by_id_args_t *cb_args;
    get_metadata_by_id_out_t   output;

    cb_args = (get_metadata_by_id_args_t *)callback_info->arg;
    handle  = callback_info->info.forward.handle;

    ret_value = HG_Get_output(handle, &output);
    if (ret_value != HG_SUCCESS)
        PGOTO_ERROR(ret_value, "Error HG_Get_output");

    if (output.res_meta.obj_id != 0) {
        // TODO free metdata
        meta = (pdc_metadata_t *)PDC_malloc(sizeof(pdc_metadata_t));
        PDC_transfer_t_to_metadata_t(&output.res_meta, meta);
    }
    else
        PGOTO_ERROR(ret_value, "No valid metadata is retrieved");

    // Execute the callback function
    if (NULL != cb_args->cb) {
        ((region_list_t *)(cb_args->args))->meta = meta;
        cb_args->cb(cb_args->args, PDC_POSIX);
    }
    else
        PGOTO_ERROR(ret_value, "NULL callback ptr");

done:
    HG_Free_output(handle, &output);
    cb_args = (get_metadata_by_id_args_t *)PDC_free(cb_args);
    HG_Destroy(handle);

    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_get_metadata_by_id_with_cb(uint64_t obj_id, perr_t (*cb)(), void *args)
{
    FUNC_ENTER(NULL);

    pdc_metadata_t *           res_meta_ptr = NULL;
    hg_return_t                hg_ret;
    perr_t                     ret_value = SUCCEED;
    uint32_t                   server_id = 0;
    hg_handle_t                get_metadata_by_id_handle;
    get_metadata_by_id_args_t *cb_args;
    get_metadata_by_id_in_t    in;

    server_id = PDC_get_server_by_obj_id(obj_id, pdc_server_size_g);
    if (server_id == (uint32_t)pdc_server_rank_g) {
        // Metadata object is local, no need to send update RPC
        ret_value = PDC_Server_get_local_metadata_by_id(obj_id, &res_meta_ptr);
        if (ret_value != SUCCEED)
            PGOTO_ERROR(FAIL, "Error with PDC_Server_get_local_metadata_by_id");

        ((region_list_t *)args)->meta = res_meta_ptr;
        // Call the callback function directly and pass in the result metadata ptr
        cb(args, PDC_POSIX);
    }
    else {
        if (PDC_Server_lookup_server_id(server_id) != SUCCEED) {
            PGOTO_ERROR(FAIL, "Error getting remote server %d addr via lookup", server_id);
        }

        HG_Create(hg_context_g, pdc_remote_server_info_g[server_id].addr, get_metadata_by_id_register_id_g,
                  &get_metadata_by_id_handle);

        cb_args       = (get_metadata_by_id_args_t *)PDC_malloc(sizeof(get_metadata_by_id_args_t));
        in.obj_id     = obj_id;
        cb_args->cb   = cb;
        cb_args->args = args;

        // TODO: Include the callback function ptr and args in the cb_args
        hg_ret = HG_Forward(get_metadata_by_id_handle, PDC_Server_get_metadata_by_id_cb, &cb_args, &in);

        if (hg_ret != HG_SUCCESS) {
            res_meta_ptr = NULL;
            HG_Destroy(get_metadata_by_id_handle);
            PGOTO_ERROR(FAIL, "Could not forward");
        }
    }

done:
    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_create_container(gen_cont_id_in_t *in, gen_cont_id_out_t *out)
{
    FUNC_ENTER(NULL);

    perr_t    ret_value = SUCCEED;
    uint32_t *hash_key;

    out->cont_id = 0;

#ifdef ENABLE_TIMING
    // Timing
    struct timeval pdc_timer_start;
    struct timeval pdc_timer_end;
    double         ht_total_sec;

    gettimeofday(&pdc_timer_start, 0);
#endif

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_lock(&total_mem_usage_mutex_g);
#endif
    total_mem_usage_g += sizeof(uint32_t);
#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_unlock(&total_mem_usage_mutex_g);
#endif

    pdc_cont_hash_table_entry_t *lookup_value;

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_lock(&pdc_container_hash_table_mutex_g);
#endif

    if (container_hash_table_g != NULL) {
        // lookup
        lookup_value = hash_table_lookup(container_hash_table_g, &in->hash_value);

        // Is this hash value exist in the Hash table?
        if (lookup_value != NULL) {
            // Check if there exist container identical to current one
            out->cont_id = lookup_value->cont_id;
        }
        else {
            hash_key = (uint32_t *)PDC_malloc(sizeof(uint32_t));
            if (hash_key == NULL)
                PGOTO_ERROR(FAIL, "Cannot allocate hash_key");
            *hash_key = in->hash_value;

            pdc_cont_hash_table_entry_t *entry =
                (pdc_cont_hash_table_entry_t *)PDC_calloc(1, sizeof(pdc_cont_hash_table_entry_t));
            strcpy(entry->cont_name, in->cont_name);
            entry->hash_value  = in->hash_value;
            entry->n_obj       = 0;
            entry->n_allocated = 0;
            entry->obj_ids     = NULL;
            entry->cont_id     = PDC_Server_gen_obj_id();
#ifdef ENABLE_MULTITHREAD
            hg_thread_mutex_lock(&total_mem_usage_mutex_g);
#endif
            total_mem_usage_g += sizeof(pdc_cont_hash_table_entry_t);
#ifdef ENABLE_MULTITHREAD
            hg_thread_mutex_unlock(&total_mem_usage_mutex_g);
#endif
            // Insert to hash table
            if (hash_table_insert(container_hash_table_g, hash_key, entry) != 1)
                PGOTO_ERROR(FAIL, "Hash table insert failed");
            else
                out->cont_id = entry->cont_id;
        }
    }
    else
        PGOTO_ERROR(FAIL, "container_hash_table_g not initialized");

#ifdef ENABLE_MULTITHREAD
    // ^ Release hash table lock
    hg_thread_mutex_unlock(&pdc_container_hash_table_mutex_g);
    hg_thread_mutex_lock(&pdc_time_mutex_g);
#endif

#ifdef ENABLE_TIMING
    // Timing
    gettimeofday(&pdc_timer_end, 0);
    ht_total_sec = PDC_get_elapsed_time_double(&pdc_timer_start, &pdc_timer_end);
    server_insert_time_g += ht_total_sec;
#endif

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_unlock(&pdc_time_mutex_g);
#endif

done:
    FUNC_LEAVE(ret_value);
}

/*
 * Delete a container by name
 *
 * \param  in[IN]       Input structure received from client, conatins metadata
 * \param  out[OUT]     Output structure to be sent back to the client
 *
 * \return Non-negative on success/Negative on failure
 */
perr_t
PDC_Server_delete_container_by_name(gen_cont_id_in_t *in, gen_cont_id_out_t *out)
{
    FUNC_ENTER(NULL);

    perr_t   ret_value = SUCCEED;
    uint32_t hash_key;

    out->cont_id = 0;

    hash_key = in->hash_value;

    pdc_cont_hash_table_entry_t *lookup_value;

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_lock(&pdc_container_hash_table_mutex_g);
#endif

    if (container_hash_table_g != NULL) {
        // lookup
        lookup_value = hash_table_lookup(container_hash_table_g, &hash_key);

        // Is this hash value exist in the Hash table?
        if (lookup_value != NULL) {
            // Check if there exist metadata identical to current one
            LOG_INFO("Found existing container with same hash value, name=%s\n", lookup_value->cont_name);
            out->cont_id = 0;
            PGOTO_DONE(ret_value);
        }
        else {
            // Check if there exist metadata identical to current one
            PGOTO_ERROR(FAIL, "Did not found existing container with same hash value, name=%s",
                        lookup_value->cont_name);
        }
    }
    else
        PGOTO_ERROR(FAIL, "container_hash_table_g not initialized");

#ifdef ENABLE_MULTITHREAD
    // ^ Release hash table lock
    hg_thread_mutex_unlock(&pdc_container_hash_table_mutex_g);
#endif

done:
    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_find_container_by_name(const char *cont_name, pdc_cont_hash_table_entry_t **out)
{
    FUNC_ENTER(NULL);

    perr_t                       ret_value = SUCCEED;
    uint32_t                     hash_key;
    pdc_cont_hash_table_entry_t *cont_entry;
    HashTableIterator            hash_table_iter;
    int                          n_entry;
    HashTablePair                pair;

    if (NULL == cont_name || NULL == out)
        PGOTO_ERROR(FAIL, "Input is NULL");

    if (container_hash_table_g != NULL) {
        // A top-level container is keyed by the unscoped hash of its own
        // name, so try that direct lookup first.
        hash_key = PDC_get_hash_by_name(cont_name);
        *out     = hash_table_lookup(container_hash_table_g, &hash_key);
        if (*out != NULL && strcmp(cont_name, (*out)->cont_name) != 0)
            *out = NULL;

        // A nested container is keyed by a hash scoped with its parent's id
        // (see PDC_Client_create_cont_id_scoped), which the caller has no way
        // to reconstruct from the bare name alone -- fall back to a linear
        // scan by name. This is inherently ambiguous if two containers share
        // the same leaf name under different parents; callers that need to
        // disambiguate should resolve by id instead (e.g. via
        // PDCcont_get_entries()/PDCcont_get()).
        if (*out == NULL) {
            n_entry = hash_table_num_entries(container_hash_table_g);
            hash_table_iterate(container_hash_table_g, &hash_table_iter);
            while (n_entry != 0 && hash_table_iter_has_more(&hash_table_iter)) {
                pair       = hash_table_iter_next(&hash_table_iter);
                cont_entry = pair.value;
                if (cont_entry != NULL && strcmp(cont_name, cont_entry->cont_name) == 0) {
                    *out = cont_entry;
                    break;
                }
            }
        }
    }
    else
        PGOTO_ERROR(FAIL, "container_hash_table_g not initialized");

    if (*out == NULL)
        PGOTO_ERROR(FAIL, "Container [%s] not found", cont_name);

done:
    FUNC_LEAVE(ret_value);
}

/*
 * Search a container by obj id
 *
 * \param  cont_id[IN]        Container  ID
 * \param  out[OUT]           Pointer to the result container
 *
 * \return Non-negative on success/Negative on failure
 */

static perr_t
PDC_Server_find_container_by_id(uint64_t cont_id, pdc_cont_hash_table_entry_t **out)
{
    FUNC_ENTER(NULL);

    perr_t                       ret_value = SUCCEED;
    pdc_cont_hash_table_entry_t *cont_entry;
    HashTableIterator            hash_table_iter;
    int                          n_entry;
    HashTablePair                pair;

    if (NULL == out)
        PGOTO_ERROR(FAIL, "Input is NULL");

    if (container_hash_table_g != NULL) {
        // Since we only have the obj id, need to iterate the entire hash table
        n_entry = hash_table_num_entries(container_hash_table_g);
        hash_table_iterate(container_hash_table_g, &hash_table_iter);

        while (n_entry != 0 && hash_table_iter_has_more(&hash_table_iter)) {
            pair       = hash_table_iter_next(&hash_table_iter);
            cont_entry = pair.value;
            if (cont_entry == NULL)
                continue;

            if (cont_entry->cont_id == cont_id) {
                *out = cont_entry;
                PGOTO_DONE(ret_value);
            }
        }
    }
    else {
        out = NULL;
        PGOTO_ERROR(FAIL, "container_hash_table_g not initialized");
    }

done:
    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_container_add_objs(int n_obj, uint64_t *obj_ids, uint8_t *entry_types, uint64_t cont_id)
{
    FUNC_ENTER(NULL);

    perr_t                       ret_value    = SUCCEED;
    pdc_cont_hash_table_entry_t *cont_entry   = NULL;
    int                          realloc_size = 0;
    int                          i, j, n_new, n_invalid = 0;
    uint64_t *                   new_ids;
    uint8_t *                    new_types;
    pbool_t                      is_dup;

    ret_value = PDC_Server_find_container_by_id(cont_id, &cont_entry);

    if (cont_entry != NULL) {
        // A container directly containing itself can never be a valid
        // hierarchy (it would make any recursive walk of its entries loop
        // forever), so reject it up front rather than let it corrupt state.
        for (i = 0; i < n_obj; i++) {
            if (entry_types[i] == PDC_ENTITY_CONT && obj_ids[i] == cont_id)
                PGOTO_ERROR(FAIL, "Container %" PRIu64 " cannot contain itself", cont_id);
        }

        // Filter out any (id, type) pair already present as a live entry,
        // so adding the same entry twice (e.g. a retried or otherwise
        // repeated call) is idempotent instead of creating a duplicate.
        //
        // Also reject ids that are structurally impossible: every real
        // container/object id is seeded as
        // PDC_SERVER_ID_INTERVEL * (origin_server_rank + 1) + sequence (see
        // PDC_Server_init() and PDC_get_server_by_obj_id()), so anything
        // below PDC_SERVER_ID_INTERVEL was never minted by any server and
        // is definitely bogus. This can't catch a well-formed id that
        // simply was never allocated (that would need a server-to-server
        // existence RPC this function doesn't have), but it's enough for
        // obviously-garbage input. Deliberately NOT doing a full existence
        // lookup via PDC_Server_find_container_by_id()/
        // PDC_Server_get_local_metadata_by_id(): those only see this one
        // server's own local hash tables, but containers are sharded
        // across servers by hash, so a perfectly legitimate entry (e.g. a
        // nested child routed to a different server than its parent, the
        // common case once child placement is scoped by parent -- see
        // PDC_Client_create_cont_id_scoped()) would otherwise be rejected
        // as "doesn't exist" just because it isn't owned by the server
        // handling this add -- breaking ordinary cross-server nesting,
        // which is the whole point of this feature.
        new_ids   = (uint64_t *)PDC_malloc(sizeof(uint64_t) * n_obj);
        new_types = (uint8_t *)PDC_malloc(sizeof(uint8_t) * n_obj);
        n_new     = 0;
        for (i = 0; i < n_obj; i++) {
            if (obj_ids[i] < PDC_SERVER_ID_INTERVEL) {
                LOG_ERROR("Entry %" PRIu64 " (type %d) is not a valid id, not adding to container %" PRIu64
                          "\n",
                          obj_ids[i], entry_types[i], cont_id);
                n_invalid++;
                continue;
            }

            is_dup = FALSE;
            for (j = 0; j < cont_entry->n_obj; j++) {
                if (cont_entry->obj_ids[j] == obj_ids[i] && cont_entry->entry_types[j] == entry_types[i]) {
                    is_dup = TRUE;
                    break;
                }
            }
            if (is_dup)
                continue;

            new_ids[n_new]   = obj_ids[i];
            new_types[n_new] = entry_types[i];
            n_new++;
        }

        // Check if need to allocate space
        if (cont_entry->n_allocated == 0) {
            // The first add may already carry more than PDC_ALLOC_BASE_NUM entries
            cont_entry->n_allocated = n_new > PDC_ALLOC_BASE_NUM ? n_new : PDC_ALLOC_BASE_NUM;
            cont_entry->obj_ids     = (uint64_t *)PDC_calloc(sizeof(uint64_t), cont_entry->n_allocated);
            cont_entry->entry_types = (uint8_t *)PDC_calloc(sizeof(uint8_t), cont_entry->n_allocated);
            total_mem_usage_g += (sizeof(uint64_t) + sizeof(uint8_t)) * cont_entry->n_allocated;
        }
        else if (cont_entry->n_allocated < cont_entry->n_obj + n_new) {
            // Extend the allocated space by twice its original size
            // or twice the n_new size, whichever greater
            realloc_size = cont_entry->n_allocated > n_new ? cont_entry->n_allocated : n_new;
            realloc_size *= 2;

            if (is_debug_g == 1) {
                LOG_DEBUG("RRealloc from %d to %d\n", cont_entry->n_allocated, realloc_size);
            }

            cont_entry->obj_ids =
                (uint64_t *)PDC_realloc(cont_entry->obj_ids, realloc_size * sizeof(uint64_t));
            if (NULL == cont_entry->obj_ids)
                PGOTO_ERROR(FAIL, "PDC_realloc failed");
            cont_entry->entry_types =
                (uint8_t *)PDC_realloc(cont_entry->entry_types, realloc_size * sizeof(uint8_t));
            if (NULL == cont_entry->entry_types)
                PGOTO_ERROR(FAIL, "PDC_realloc failed");
            total_mem_usage_g -= (sizeof(uint64_t) + sizeof(uint8_t)) * cont_entry->n_allocated;

            cont_entry->n_allocated = realloc_size;
            total_mem_usage_g += (sizeof(uint64_t) + sizeof(uint8_t)) * cont_entry->n_allocated;
        }

        // Append the new (deduplicated) ids
        if (n_new > 0) {
            memcpy(cont_entry->obj_ids + cont_entry->n_obj, new_ids, n_new * sizeof(uint64_t));
            memcpy(cont_entry->entry_types + cont_entry->n_obj, new_types, n_new * sizeof(uint8_t));
            cont_entry->n_obj += n_new;
        }
        new_ids   = (uint64_t *)PDC_free(new_ids);
        new_types = (uint8_t *)PDC_free(new_types);

        // Debug prints
        if (is_debug_g == 1) {
            LOG_DEBUG("Add %d objects to container %" PRIu64 ", total %d\n", n_new, cont_id,
                      cont_entry->n_obj - cont_entry->n_deleted);
        }

        if (n_invalid > 0)
            PGOTO_ERROR(FAIL,
                        "%d of %d entries requested for addition to container %" PRIu64
                        " were not valid ids and were not added",
                        n_invalid, n_obj, cont_id);
    }
    else
        PGOTO_ERROR(FAIL, "Container %" PRIu64 " not found", cont_id);

done:
    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_container_del_objs(int n_obj, uint64_t *obj_ids, uint8_t *entry_types ATTRIBUTE(unused),
                              uint64_t cont_id)
{
    FUNC_ENTER(NULL);

    perr_t                       ret_value  = SUCCEED;
    pdc_cont_hash_table_entry_t *cont_entry = NULL;
    int                          i, j;
    int                          n_deletes = 0;

    ret_value = PDC_Server_find_container_by_id(cont_id, &cont_entry);

    if (cont_entry != NULL) {
        for (i = 0; i < n_obj; i++) {
            for (j = 0; j < cont_entry->n_obj; j++) {
                if (cont_entry->obj_ids[j] == obj_ids[i]) {
                    cont_entry->obj_ids[j]     = 0;
                    cont_entry->entry_types[j] = 0;
                    cont_entry->n_deleted++;
                    n_deletes++;
                    break;
                }
            }
        }
        LOG_DEBUG("Successfully deleted %d objects\n", n_deletes);

        if (n_deletes != n_obj)
            PGOTO_ERROR(FAIL,
                        "%d of %d entries requested for deletion from container %" PRIu64
                        " were not found (already deleted, or never added)",
                        n_obj - n_deletes, n_obj, cont_id);
    }
    else
        PGOTO_ERROR(FAIL, "Container %" PRIu64 " not found", cont_id);

done:
    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_container_get_entries(uint64_t cont_id, int *n_obj, uint64_t **obj_ids, uint8_t **entry_types)
{
    FUNC_ENTER(NULL);

    perr_t                       ret_value  = SUCCEED;
    pdc_cont_hash_table_entry_t *cont_entry = NULL;
    int                          i, n_live = 0;

    *n_obj       = 0;
    *obj_ids     = NULL;
    *entry_types = NULL;

    ret_value = PDC_Server_find_container_by_id(cont_id, &cont_entry);
    if (cont_entry == NULL)
        PGOTO_ERROR(FAIL, "Container %" PRIu64 " not found", cont_id);

    if (cont_entry->n_obj - cont_entry->n_deleted <= 0)
        PGOTO_DONE(SUCCEED);

    *obj_ids     = (uint64_t *)PDC_malloc(sizeof(uint64_t) * (cont_entry->n_obj - cont_entry->n_deleted));
    *entry_types = (uint8_t *)PDC_malloc(sizeof(uint8_t) * (cont_entry->n_obj - cont_entry->n_deleted));
    for (i = 0; i < cont_entry->n_obj; i++) {
        // obj_ids are never 0 in practice (ids are minted starting from
        // PDC_SEQ_ID_INIT_VALUE), so a 0 here unambiguously marks a deleted slot
        if (cont_entry->obj_ids[i] == 0)
            continue;
        (*obj_ids)[n_live]     = cont_entry->obj_ids[i];
        (*entry_types)[n_live] = cont_entry->entry_types[i];
        n_live++;
    }
    *n_obj = n_live;

done:
    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_container_get_name(uint64_t cont_id, char **cont_name)
{
    FUNC_ENTER(NULL);

    perr_t                       ret_value  = SUCCEED;
    pdc_cont_hash_table_entry_t *cont_entry = NULL;
    pdc_metadata_t *             obj_meta   = NULL;

    *cont_name = NULL;

    ret_value = PDC_Server_find_container_by_id(cont_id, &cont_entry);
    if (cont_entry == NULL) {
        // Entries returned by PDC_Server_container_get_entries() can be
        // either containers or plain objects (see pdc_entity_type_t), so a
        // caller resolving an arbitrary entry's name by id has no way to
        // know which lookup to use ahead of time. Fall back to the object
        // metadata table before giving up.
        ret_value = PDC_Server_get_local_metadata_by_id(cont_id, &obj_meta);
        if (obj_meta == NULL)
            PGOTO_ERROR(FAIL, "Entry %" PRIu64 " not found as container or object", cont_id);
        *cont_name = strdup(obj_meta->obj_name);
        PGOTO_DONE(SUCCEED);
    }

    // Caller owns the returned copy; cont_entry->cont_name is live server
    // state that can be reused/freed independently of this lookup.
    *cont_name = strdup(cont_entry->cont_name);

done:
    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_container_add_tags(uint64_t cont_id, char *tags)
{
    FUNC_ENTER(NULL);

    perr_t                       ret_value  = SUCCEED;
    pdc_cont_hash_table_entry_t *cont_entry = NULL;

    ret_value = PDC_Server_find_container_by_id(cont_id, &cont_entry);

    if (cont_entry != NULL && tags != NULL)
        strncat(cont_entry->tags, tags, TAG_LEN_MAX - strlen(cont_entry->tags) - 1);
    else
        PGOTO_ERROR(FAIL, "Container %" PRIu64 " not found", cont_id);

done:
    FUNC_LEAVE(ret_value);
}

static perr_t
PDC_copy_all_storage_meta(pdc_metadata_t *meta, region_storage_meta_t **storage_meta, int *n_region)
{
    FUNC_ENTER(NULL);

    perr_t         ret_value  = SUCCEED;
    region_list_t *region_elt = NULL, *region_head = NULL;
    int            i, region_cnt;

    if (meta == NULL)
        PGOTO_ERROR(FAIL, "meta was NULL");
    if (storage_meta == NULL)
        PGOTO_ERROR(FAIL, "storage_meta was NULL");

    region_head = meta->storage_region_list_head;
    DL_COUNT(region_head, region_elt, region_cnt);
    *n_region     = region_cnt;
    *storage_meta = (region_storage_meta_t *)PDC_calloc(sizeof(region_storage_meta_t), region_cnt);

    i = 0;
    DL_FOREACH(region_head, region_elt)
    {
        (*storage_meta)[i].obj_id = meta->obj_id;
        (*storage_meta)[i].size   = region_elt->data_size;
        PDC_region_list_t_to_transfer(region_elt, &((*storage_meta)[i].region_transfer));

        // Check if cache available
        if (strstr(region_elt->cache_location, "PDCcache") != NULL) {
            strcpy((*storage_meta)[i].storage_location, region_elt->cache_location);
            (*storage_meta)[i].offset = region_elt->cache_offset;
        }
        else {
            strcpy((*storage_meta)[i].storage_location, region_elt->storage_location);
            (*storage_meta)[i].offset = region_elt->offset;
        }
        i++;
    }

done:
    FUNC_LEAVE(ret_value);
}

// Get storage metadata of objects with a list of names and transfer back to client
static perr_t
PDC_Server_get_storage_meta_by_names(query_read_names_args_t *args)
{
    FUNC_ENTER(NULL);

    hg_return_t             hg_ret = HG_SUCCESS;
    perr_t                  ret_value;
    hg_handle_t             rpc_handle;
    hg_bulk_t               bulk_handle;
    bulk_rpc_in_t           bulk_rpc_in;
    void **                 buf_ptrs;
    hg_size_t *             buf_sizes;
    uint32_t                client_id;
    char *                  obj_name;
    pdc_metadata_t *        meta = NULL;
    int                     i = 0, j = 0;
    region_storage_meta_t **all_storage_meta;
    int *                   all_nregion, total_region;

    // Get the storage meta for each queried object name
    all_storage_meta = (region_storage_meta_t **)PDC_calloc(sizeof(region_storage_meta_t *), args->cnt);
    all_nregion      = (int *)PDC_calloc(sizeof(int), args->cnt);

    total_region = 0;
    for (i = 0; i < args->cnt; i++) {
        obj_name = args->obj_names[i];

        // FIXME: currently assumes timestep 0
        PDC_Server_search_with_name_timestep(obj_name, PDC_get_hash_by_name(obj_name), 0, &meta);
        if (meta == NULL) {
            LOG_ERROR("No metadata with name [%s] found\n", obj_name);
            continue;
        }

        ret_value = PDC_copy_all_storage_meta(meta, &(all_storage_meta[i]), &(all_nregion[i]));
        if (ret_value != SUCCEED) {
            LOG_ERROR("Error when getting storage meta for [%s]\n", obj_name);
            continue;
        }
        total_region += all_nregion[i];

        if (all_storage_meta[i]->storage_location[1] != 'g')
            LOG_ERROR("Error with storage meta for [%s], obj_id %" PRIu64 ", loc [%s], offset "
                      "%" PRIu64 "\n",
                      obj_name, all_storage_meta[i]->obj_id, all_storage_meta[i]->storage_location,
                      all_storage_meta[i]->offset);
    } // End for cnt

    // Now the storage meta is stored in all_storage_meta;
    client_id = args->client_id;
    if (PDC_Server_lookup_client(client_id) != SUCCEED) {
        PGOTO_ERROR(FAIL, "Error getting client %d addr via lookup", client_id);
    }

    // Now we have all the storage metadata of the queried objects, send them back to client with
    // bulk transfer to args->origin_id
    // Prepare bulk ptrs, buf_ptrs[0] is task_id
    int nbuf  = total_region + 1;
    buf_sizes = (hg_size_t *)PDC_calloc(nbuf, sizeof(hg_size_t));
    buf_ptrs  = (void **)PDC_calloc(nbuf, sizeof(void *));

    buf_ptrs[0]  = &(args->client_seq_id);
    buf_sizes[0] = sizeof(int);

    int iter = 1;
    for (i = 0; i < args->cnt; i++) {
        for (j = 0; j < all_nregion[i]; j++) {
            buf_ptrs[iter]  = &(all_storage_meta[i][j]);
            buf_sizes[iter] = sizeof(region_storage_meta_t);
            iter++;
        }
    }

    /* Register memory */
    hg_ret = HG_Bulk_create(hg_class_g, nbuf, buf_ptrs, buf_sizes, HG_BULK_READ_ONLY, &bulk_handle);
    if (hg_ret != HG_SUCCESS)
        PGOTO_ERROR(FAIL, "Could not create bulk data handle");
    if (pdc_client_info_g[client_id].addr == NULL)
        PGOTO_ERROR(FAIL, "Error with client %d addr", client_id);
    hg_ret = HG_Create(hg_context_g, pdc_client_info_g[client_id].addr,
                       send_client_storage_meta_rpc_register_id_g, &rpc_handle);
    if (hg_ret != HG_SUCCESS)
        PGOTO_ERROR(FAIL, "Could not create handle");

    /* Fill input structure */
    bulk_rpc_in.cnt         = total_region;
    bulk_rpc_in.seq_id      = args->client_seq_id;
    bulk_rpc_in.origin      = pdc_server_rank_g;
    bulk_rpc_in.bulk_handle = bulk_handle;

    hg_ret = HG_Forward(rpc_handle, PDC_check_int_ret_cb, NULL, &bulk_rpc_in);
    if (hg_ret != HG_SUCCESS)
        PGOTO_ERROR(FAIL, "Could not forward call");

    HG_Destroy(rpc_handle);

done:
    FUNC_LEAVE(ret_value);
}

/*
 * Wrapper function for callback
 *
 * \param  callback_info[IN]              Callback info pointer
 *
 * \return Non-negative on success/Negative on failure
 */
hg_return_t
PDC_Server_query_read_names_clinet_cb(const struct hg_cb_info *callback_info)
{
    FUNC_ENTER(NULL);

    PDC_Server_get_storage_meta_by_names((query_read_names_args_t *)callback_info->arg);

    FUNC_LEAVE(HG_SUCCESS);
}

perr_t
PDC_free_cont_hash_table()
{
    FUNC_ENTER(NULL);

    if (container_hash_table_g != NULL)
        hash_table_free(container_hash_table_g);

    FUNC_LEAVE(SUCCEED);
}

/*
 * Add the kvtag received from one client to the corresponding metadata structure
 *
 * \param  in[IN]       Input structure received from client
 * \param  out[OUT]     Output structure to be sent back to the client
 *
 * \return Non-negative on success/Negative on failure
 */
static perr_t
PDC_add_kvtag_to_list(pdc_kvtag_list_t **list_head, pdc_kvtag_t *tag)
{
    FUNC_ENTER(NULL);

    perr_t            ret_value = SUCCEED;
    pdc_kvtag_list_t *new_list_item;
    pdc_kvtag_t *     newtag;

    PDC_kvtag_dup(tag, &newtag);
    new_list_item        = (pdc_kvtag_list_t *)PDC_calloc(1, sizeof(pdc_kvtag_list_t));
    new_list_item->kvtag = newtag;
    DL_APPEND(*list_head, new_list_item);

    FUNC_LEAVE(ret_value);
}

static perr_t
PDC_Server_add_kvtag_rocksdb(metadata_add_kvtag_in_t *in, metadata_add_tag_out_t *out)
{
    FUNC_ENTER(NULL);

    perr_t ret_value = SUCCEED;
#ifdef ENABLE_ROCKSDB
    rocksdb_writeoptions_t *writeoptions             = rocksdb_writeoptions_create();
    char                    rocksdb_key[TAG_LEN_MAX] = {0};
    sprintf(rocksdb_key, "%lu`%s", in->obj_id, in->kvtag.name);
    char *err = NULL;
    // Debug
    rocksdb_put(rocksdb_g, writeoptions, rocksdb_key, strlen(rocksdb_key) + 1, in->kvtag.value,
                in->kvtag.size, &err);
    if (err != NULL) {
        LOG_ERROR("Error with rocksdb_put %s, [%s]\n", in->kvtag.name, err);
        ret_value = FAIL;
    }
    else
        out->ret = 1;
#else
    LOG_ERROR("Enabled rocksdb but PDC is not compiled with it\n");
    ret_value = FAIL;
#endif

    FUNC_LEAVE(ret_value);
}

static perr_t
PDC_Server_add_kvtag_sqlite3(metadata_add_kvtag_in_t *in, metadata_add_tag_out_t *out)
{
    FUNC_ENTER(NULL);

    perr_t ret_value = SUCCEED;
#ifdef ENABLE_SQLITE3
    char  sql[TAG_LEN_MAX] = {0};
    char *errMessage       = NULL;

    if (in->kvtag.type == PDC_STRING || in->kvtag.type == PDC_CHAR) {
        sprintf(sql, "INSERT INTO objects (objid, name, value_text) VALUES (%llu, '%s', '%s');", in->obj_id,
                in->kvtag.name, (char *)in->kvtag.value);
    }
    else if (in->kvtag.type == PDC_INT && in->kvtag.size == sizeof(int)) {
        sprintf(sql, "INSERT INTO objects (objid, name, value_int) VALUES (%llu, '%s', '%d');", in->obj_id,
                in->kvtag.name, *((int *)in->kvtag.value));
    }
    else if (in->kvtag.type == PDC_FLOAT && in->kvtag.size == sizeof(float)) {
        sprintf(sql, "INSERT INTO objects (objid, name, value_float) VALUES (%llu, '%s', '%f');", in->obj_id,
                in->kvtag.name, *((float *)in->kvtag.value));
    }
    else if (in->kvtag.type == PDC_DOUBLE && in->kvtag.size == sizeof(double)) {
        sprintf(sql, "INSERT INTO objects (objid, name, value_double) VALUES (%llu, '%s', '%lf');",
                in->obj_id, in->kvtag.name, *((double *)in->kvtag.value));
    }
    else
        PGOTO_ERROR(FAIL, "Datatype not supported %d", in->kvtag.type);

    sqlite3_exec(sqlite3_db_g, sql, NULL, 0, &errMessage);

    if (errMessage)
        LOG_ERROR("Error from SQLite %s\n", errMessage);
    else
        out->ret = 1;

done:
#else
    LOG_ERROR("Enabled SQLite3 but PDC is not compiled with it\n");
    ret_value = FAIL;
#endif

    FUNC_LEAVE(ret_value);
}

static perr_t
PDC_Server_add_kvtag_someta(metadata_add_kvtag_in_t *in, metadata_add_tag_out_t *out)
{
    FUNC_ENTER(NULL);

    perr_t                       ret_value = SUCCEED;
    pdc_hash_table_entry_head *  lookup_value;
    pdc_cont_hash_table_entry_t *cont_lookup_value;
    uint32_t                     hash_key;

    hash_key = in->hash_value;

    lookup_value = hash_table_lookup(metadata_hash_table_g, &hash_key);
    if (lookup_value != NULL) {
        pdc_metadata_t *target;
        target = find_metadata_by_id_from_list(lookup_value->metadata, in->obj_id);
        if (target != NULL) {
            PDC_add_kvtag_to_list(&target->kvtag_list_head, &in->kvtag);
            out->ret = 1;
        } // if (lookup_value != NULL)
        else {
            // Object not found
            ret_value = FAIL;
            out->ret  = -1;
        }
    }      // if lookup_value != NULL
    else { // look for containers
        // Look up by the container's actual id, not by re-hashing a name:
        // containers nested under a parent are filed in
        // container_hash_table_g under a hash scoped by their parent (see
        // PDC_Client_create_cont_id_scoped()), not a plain name hash, so a
        // hash_key lookup here would miss any such container even though
        // in->obj_id (its real meta id) is right there in the request.
        // PDC_Server_find_container_by_id() is what every other
        // container-by-id operation (add/del/get_entries/get_name) already
        // uses for exactly this reason.
        PDC_Server_find_container_by_id(in->obj_id, &cont_lookup_value);
        if (cont_lookup_value != NULL) {
            PDC_add_kvtag_to_list(&cont_lookup_value->kvtag_list_head, &in->kvtag);
            out->ret = 1;
        }
        else {
            LOG_ERROR("Add tag target %" PRIu64 " not found\n", in->obj_id);
            ret_value = FAIL;
            out->ret  = -1;
        }
    }

    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_add_kvtag(metadata_add_kvtag_in_t *in, metadata_add_tag_out_t *out)
{
    FUNC_ENTER(NULL);

    perr_t ret_value = SUCCEED;
#ifdef ENABLE_MULTITHREAD
    int unlocked;
#endif

#ifdef ENABLE_TIMING
    struct timeval pdc_timer_start;
    struct timeval pdc_timer_end;
    double         ht_total_sec;
    gettimeofday(&pdc_timer_start, 0);
#endif

    out->ret = -1;

#ifdef ENABLE_MULTITHREAD
    // Obtain lock for hash table
    unlocked = 0;
    hg_thread_mutex_lock(&pdc_metadata_hash_table_mutex_g);
#endif

    if (use_rocksdb_g == 1) {
        ret_value = PDC_Server_add_kvtag_rocksdb(in, out);
        if (ret_value != SUCCEED)
            PGOTO_ERROR(FAIL, "Error with PDC_Server_add_kvtag_rocksdb");
    } // End if rocksdb
    else if (use_sqlite3_g == 1) {
        ret_value = PDC_Server_add_kvtag_sqlite3(in, out);
        if (ret_value != SUCCEED)
            PGOTO_ERROR(FAIL, "Error with PDC_Server_add_kvtag_sqlite3");
    } // End if sqlite3
    else {
        ret_value = PDC_Server_add_kvtag_someta(in, out);
        if (ret_value != SUCCEED)
            PGOTO_ERROR(FAIL, "Error with PDC_Server_add_kvtag_someta");
    }

done:
#ifdef ENABLE_MULTITHREAD
    // ^ Release hash table lock
    hg_thread_mutex_unlock(&pdc_metadata_hash_table_mutex_g);
    unlocked = 1;
#endif

#ifdef ENABLE_TIMING
    // Timing
    gettimeofday(&pdc_timer_end, 0);
    ht_total_sec = PDC_get_elapsed_time_double(&pdc_timer_start, &pdc_timer_end);
#endif

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_lock(&pdc_time_mutex_g);
#endif

#ifdef ENABLE_TIMING
    server_update_time_g += ht_total_sec;
#endif

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_unlock(&pdc_time_mutex_g);
#endif

#ifdef ENABLE_MULTITHREAD
    if (unlocked == 0)
        hg_thread_mutex_unlock(&pdc_metadata_hash_table_mutex_g);
#endif
    FUNC_LEAVE(ret_value);
}

static perr_t
PDC_get_kvtag_value_from_list(pdc_kvtag_list_t **list_head, char *key, metadata_get_kvtag_out_t *out)
{
    FUNC_ENTER(NULL);

    perr_t            ret_value = SUCCEED;
    pdc_kvtag_list_t *elt;

    DL_FOREACH(*list_head, elt)
    {
        if (strcmp(elt->kvtag->name, key) == 0) {
            out->kvtag.name  = elt->kvtag->name;
            out->kvtag.size  = elt->kvtag->size;
            out->kvtag.value = elt->kvtag->value;
            out->kvtag.type  = elt->kvtag->type;
            break;
        }
    }

    FUNC_LEAVE(ret_value);
}

#ifdef ENABLE_SQLITE3
static int
sqlite_get_kvtag_callback(void *data, int argc, char **argv, char **colName)
{
    FUNC_ENTER(NULL);

    pdc_kvtag_t *out = (pdc_kvtag_t *)data;

    for (int i = 0; i < argc; i++) {
        if (NULL != argv[i]) {
            if (0 == strcmp(colName[i], "value_int")) {
                int *int_tmp = (int *)PDC_malloc(sizeof(int));
                *int_tmp     = atoi(argv[i]);
                out->value   = (void *)int_tmp;
                out->size    = sizeof(int);
                break;
            }
            else if (0 == strcmp(colName[i], "value_real")) {
                float *float_tmp = (float *)PDC_malloc(sizeof(float));
                *float_tmp       = (float)atof(argv[i]);
                out->value       = (void *)float_tmp;
                out->size        = sizeof(float);
                break;
            }
            else if (0 == strcmp(colName[i], "value_double")) {
                double *double_tmp = (double *)PDC_malloc(sizeof(double));
                *double_tmp        = atof(argv[i]);
                out->value         = (void *)double_tmp;
                out->size          = sizeof(double);
                break;
            }
            else if (0 == strcmp(colName[i], "value_text")) {
                out->value = strdup(argv[i]);
                out->size  = strlen(argv[i]) + 1;
                break;
            }
            else {
                out->value = NULL;
                FUNC_LEAVE(0);
            }
        }
    }

    FUNC_LEAVE(0);
}
#endif

static perr_t
PDC_Server_get_kvtag_rocksdb(metadata_get_kvtag_in_t *in, metadata_get_kvtag_out_t *out)
{
    FUNC_ENTER(NULL);

    perr_t ret_value = SUCCEED;

#ifdef ENABLE_ROCKSDB
    rocksdb_readoptions_t *readoptions              = rocksdb_readoptions_create();
    char                   rocksdb_key[TAG_LEN_MAX] = {0};
    sprintf(rocksdb_key, "%lu`%s", in->obj_id, in->key);
    char * err = NULL;
    size_t len;
    char * value = rocksdb_get(rocksdb_g, readoptions, rocksdb_key, strlen(rocksdb_key) + 1, &len, &err);
    if (value == NULL) {
        LOG_ERROR("Error with rocksdb_get %s, [%s]\n", in->key, err);
        ret_value = FAIL;
    }
    out->kvtag.name  = in->key;
    out->kvtag.size  = len;
    out->kvtag.value = value;
    out->ret         = 1;
#else
    LOG_ERROR("Enabled rocksdb but PDC is not compiled with it\n");
    ret_value = FAIL;
#endif

    FUNC_LEAVE(ret_value);
}

static perr_t
PDC_Server_get_kvtag_sqlite3(metadata_get_kvtag_in_t *in, metadata_get_kvtag_out_t *out)
{
    FUNC_ENTER(NULL);

    perr_t ret_value = SUCCEED;
#ifdef ENABLE_SQLITE3
    char  sql[TAG_LEN_MAX];
    char *errMessage = NULL;
    sprintf(sql,
            "SELECT value_text, value_int, value_float, value_double, value_blob FROM objects WHERE "
            "objid = %llu AND name = \'%s\';",
            in->obj_id, in->key);

    sqlite3_exec(sqlite3_db_g, sql, sqlite_get_kvtag_callback, &out->kvtag, &errMessage);
    if (errMessage) {
        LOG_ERROR("Error from SQLite %s\n", errMessage);
    }
    else {
        // size and value is filled in sqlite_get_kvtag_callback
        out->kvtag.name = in->key;
        out->ret        = 1;
    }
#else
    LOG_ERROR("Enabled SQLite3 but PDC is not compiled with it\n");
    ret_value = FAIL;
#endif

    FUNC_LEAVE(ret_value);
}

static perr_t
PDC_Server_get_kvtag_someta(metadata_get_kvtag_in_t *in, metadata_get_kvtag_out_t *out)
{
    FUNC_ENTER(NULL);

    perr_t                       ret_value = SUCCEED;
    uint32_t                     hash_key;
    uint64_t                     obj_id;
    pdc_hash_table_entry_head *  lookup_value;
    pdc_cont_hash_table_entry_t *cont_lookup_value;

    hash_key = in->hash_value;
    obj_id   = in->obj_id;

    lookup_value = hash_table_lookup(metadata_hash_table_g, &hash_key);
    if (lookup_value != NULL) {
        pdc_metadata_t *target;
        target = find_metadata_by_id_from_list(lookup_value->metadata, obj_id);
        if (target != NULL) {
            PDC_get_kvtag_value_from_list(&target->kvtag_list_head, in->key, out);
            out->ret = 1;
        }
        else {
            ret_value = FAIL;
            out->ret  = -1;
        }
    }
    else {
        // See the matching comment in PDC_Server_add_kvtag_someta(): look
        // up the container by its actual id, not by re-hashing a name.
        PDC_Server_find_container_by_id(obj_id, &cont_lookup_value);
        if (cont_lookup_value != NULL) {
            PDC_get_kvtag_value_from_list(&cont_lookup_value->kvtag_list_head, in->key, out);
            out->ret = 1;
        }
        else {
            ret_value = FAIL;
            out->ret  = -1;
        }
    }

    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_get_kvtag(metadata_get_kvtag_in_t *in, metadata_get_kvtag_out_t *out)
{
    FUNC_ENTER(NULL);

    perr_t ret_value = SUCCEED;
#ifdef ENABLE_MULTITHREAD
    int unlocked;
#endif

#ifdef ENABLE_TIMING
    struct timeval pdc_timer_start;
    struct timeval pdc_timer_end;
    double         ht_total_sec;
    gettimeofday(&pdc_timer_start, 0);
#endif

    out->ret = -1;

#ifdef ENABLE_MULTITHREAD
    // Obtain lock for hash table
    unlocked = 0;
    hg_thread_mutex_lock(&pdc_metadata_hash_table_mutex_g);
#endif

    if (use_rocksdb_g == 1) {
        ret_value = PDC_Server_get_kvtag_rocksdb(in, out);
        if (ret_value != SUCCEED)
            PGOTO_ERROR(FAIL, "Error with PDC_Server_get_kvtag_rocksdb");
    }
    else if (use_sqlite3_g == 1) {
        ret_value = PDC_Server_get_kvtag_sqlite3(in, out);
        if (ret_value != SUCCEED)
            PGOTO_ERROR(FAIL, "Error with PDC_Server_get_kvtag_sqlite3");
    }
    else {
        // Someta
        ret_value = PDC_Server_get_kvtag_someta(in, out);
        if (ret_value != SUCCEED)
            PGOTO_ERROR(FAIL, "Error with PDC_Server_get_kvtag_someta");
    }

done:
#ifdef ENABLE_MULTITHREAD
    // ^ Release hash table lock
    hg_thread_mutex_unlock(&pdc_metadata_hash_table_mutex_g);
    unlocked = 1;
#endif

#ifdef ENABLE_TIMING
    // Timing
    gettimeofday(&pdc_timer_end, 0);
    ht_total_sec = PDC_get_elapsed_time_double(&pdc_timer_start, &pdc_timer_end);
#endif

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_lock(&pdc_time_mutex_g);
#endif

#ifdef ENABLE_TIMING
    server_update_time_g += ht_total_sec;
#endif

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_unlock(&pdc_time_mutex_g);
#endif

#ifdef ENABLE_MULTITHREAD
    if (unlocked == 0)
        hg_thread_mutex_unlock(&pdc_metadata_hash_table_mutex_g);
#endif
    FUNC_LEAVE(ret_value);
}

static perr_t
PDC_del_kvtag_value_from_list(pdc_kvtag_list_t **list_head, char *key)
{
    FUNC_ENTER(NULL);

    perr_t            ret_value = SUCCEED;
    pdc_kvtag_list_t *elt;

    DL_FOREACH(*list_head, elt)
    {
        if (strcmp(elt->kvtag->name, key) == 0) {
            elt->kvtag->name  = (char *)PDC_free(elt->kvtag->name);
            elt->kvtag->value = (void *)PDC_free(elt->kvtag->value);
            elt->kvtag        = (pdc_kvtag_t *)PDC_free(elt->kvtag);
            DL_DELETE(*list_head, elt);
            elt = (pdc_kvtag_list_t *)PDC_free(elt);
            break;
        }
    }

    FUNC_LEAVE(ret_value);
}

static perr_t
PDC_Server_del_kvtag_rocksdb(metadata_get_kvtag_in_t *in, metadata_add_tag_out_t *out)
{
    FUNC_ENTER(NULL);

    perr_t ret_value = SUCCEED;
#ifdef ENABLE_ROCKSDB
    char *                  err                      = NULL;
    char                    rocksdb_key[TAG_LEN_MAX] = {0};
    rocksdb_writeoptions_t *writeoptions             = rocksdb_writeoptions_create();

    sprintf(rocksdb_key, "%lu`%s", in->obj_id, in->key);
    rocksdb_delete(rocksdb_g, writeoptions, rocksdb_key, strlen(rocksdb_key) + 1, &err);
    if (err != NULL) {
        LOG_ERROR("Error with rocksdb_delete [%s], [%s]\n", in->key, err);
        ret_value = FAIL;
    }
    else
        out->ret = 1;
#else
    LOG_ERROR("Enabled rocksdb but PDC is not compiled with it\n");
    ret_value = FAIL;
#endif

    FUNC_LEAVE(ret_value);
}

static perr_t
PDC_Server_del_kvtag_sqlite3(metadata_get_kvtag_in_t *in, metadata_add_tag_out_t *out)
{
    FUNC_ENTER(NULL);

    perr_t ret_value = SUCCEED;
#ifdef ENABLE_SQLITE3
    char  sql[TAG_LEN_MAX];
    char *errMessage = NULL;

    sprintf(sql, "DELETE FROM objects WHERE objid = %llu AND name = \'%s\';", in->obj_id, in->key);

    sqlite3_exec(sqlite3_db_g, sql, NULL, 0, &errMessage);
    if (errMessage) {
        LOG_ERROR("Error from SQLite %s\n", errMessage);
        ret_value = FAIL;
    }
    else
        out->ret = 1;
#else
    LOG_ERROR("Enabled SQLite3 but PDC is not compiled with it\n");
    ret_value = FAIL;
#endif

    FUNC_LEAVE(ret_value);
}

static perr_t
PDC_Server_del_kvtag_someta(metadata_get_kvtag_in_t *in, metadata_add_tag_out_t *out)
{
    FUNC_ENTER(NULL);

    perr_t                       ret_value = SUCCEED;
    uint32_t                     hash_key;
    uint64_t                     obj_id;
    pdc_hash_table_entry_head *  lookup_value;
    pdc_cont_hash_table_entry_t *cont_lookup_value;

    hash_key = in->hash_value;
    obj_id   = in->obj_id;

    // Look obj tags first
    lookup_value = hash_table_lookup(metadata_hash_table_g, &hash_key);
    if (lookup_value != NULL) {
        pdc_metadata_t *target;
        target = find_metadata_by_id_from_list(lookup_value->metadata, obj_id);
        if (target != NULL) {
            ret_value = PDC_del_kvtag_value_from_list(&target->kvtag_list_head, in->key);
            out->ret  = 1;
        }
        else {
            ret_value = FAIL;
            out->ret  = -1;
            LOG_ERROR("Failed to find requested kvtag [%s]\n", in->key);
        }
    }
    else {
        // See the matching comment in PDC_Server_add_kvtag_someta(): look
        // up the container by its actual id, not by re-hashing a name.
        PDC_Server_find_container_by_id(obj_id, &cont_lookup_value);
        if (cont_lookup_value != NULL) {
            PDC_del_kvtag_value_from_list(&cont_lookup_value->kvtag_list_head, in->key);
            out->ret = 1;
        }
        else {
            ret_value = FAIL;
            out->ret  = -1;
            LOG_ERROR("Failed to find requested kvtag [%s]\n", in->key);
        }
    }

    FUNC_LEAVE(ret_value);
}

perr_t
PDC_Server_del_kvtag(metadata_get_kvtag_in_t *in, metadata_add_tag_out_t *out)
{
    FUNC_ENTER(NULL);

    perr_t ret_value = SUCCEED;
#ifdef ENABLE_MULTITHREAD
    int unlocked;
#endif

#ifdef ENABLE_TIMING
    struct timeval pdc_timer_start;
    struct timeval pdc_timer_end;
    double         ht_total_sec;
    gettimeofday(&pdc_timer_start, 0);
#endif

    out->ret = -1;

#ifdef ENABLE_MULTITHREAD
    // Obtain lock for hash table
    hg_thread_mutex_lock(&pdc_metadata_hash_table_mutex_g);
#endif

    if (use_rocksdb_g) {
        ret_value = PDC_Server_del_kvtag_rocksdb(in, out);
        if (ret_value != SUCCEED)
            PGOTO_ERROR(FAIL, "Error with PDC_Server_del_kvtag_rocksdb");
    }
    else if (use_sqlite3_g) {
        ret_value = PDC_Server_del_kvtag_sqlite3(in, out);
        if (ret_value != SUCCEED)
            PGOTO_ERROR(FAIL, "Error with PDC_Server_del_kvtag_sqlite3");
    }
    else {
        ret_value = PDC_Server_del_kvtag_someta(in, out);
        if (ret_value != SUCCEED)
            PGOTO_ERROR(FAIL, "Error with PDC_Server_del_kvtag_someta");
    }

done:
#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_unlock(&pdc_metadata_hash_table_mutex_g);
#endif

#ifdef ENABLE_TIMING
    // Timing
    gettimeofday(&pdc_timer_end, 0);
    ht_total_sec = PDC_get_elapsed_time_double(&pdc_timer_start, &pdc_timer_end);

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_lock(&pdc_time_mutex_g);
#endif

    server_update_time_g += ht_total_sec;

#ifdef ENABLE_MULTITHREAD
    hg_thread_mutex_unlock(&pdc_time_mutex_g);
#endif

#endif // End ENABLE_TIMING
    FUNC_LEAVE(ret_value);
}
