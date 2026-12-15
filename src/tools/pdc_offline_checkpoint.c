#include "pdc_offline_checkpoint.h"

#include <dirent.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>

#include "bulki.h"
#include "bulki_serde.h"
#include "pdc_checkpoint_format.h"
#include "pdc_logger.h"
#include "pdc_server_metadata.h"
#include "pdc_utlist.h"

#define PDC_OFFLINE_CHECKPOINT_MAX_METADATA_COUNT 10000000
#define PDC_OFFLINE_CHECKPOINT_MAX_REGION_COUNT   1000000
#define PDC_OFFLINE_CHECKPOINT_MAX_HIST_NBIN      65536
#define PDC_OFFLINE_CHECKPOINT_MAX_KVTAG_KEY_LEN  65536
#define PDC_OFFLINE_CHECKPOINT_MAX_KVTAG_SIZE     (1u << 24)

static int
path_is_regular_file(const char *path)
{
    struct stat st;

    if (stat(path, &st) != 0)
        return 0;
    return S_ISREG(st.st_mode);
}

static void
append_file_node(FileNameNode **head, FileNameNode **tail, char *full_path)
{
    FileNameNode *node = (FileNameNode *)malloc(sizeof(FileNameNode));

    node->file_name = full_path;
    node->next      = NULL;
    if (*head == NULL) {
        *head = node;
        *tail = node;
    }
    else {
        (*tail)->next = node;
        *tail         = node;
    }
}

static char *
join_checkpoint_path(const char *dir, const char *subdir, const char *fname)
{
    size_t dir_len    = strlen(dir);
    size_t sub_len    = subdir ? strlen(subdir) : 0;
    size_t fn_len     = strlen(fname);
    int    need_slash = (dir_len > 0 && dir[dir_len - 1] != '/');
    size_t total;
    char * path;

    total = dir_len + (need_slash ? 1 : 0) + (subdir ? (sub_len + 1) : 0) + fn_len + 1;
    path  = (char *)malloc(total);
    if (path == NULL)
        return NULL;

    if (subdir)
        snprintf(path, total, "%s%s%s/%s", dir, need_slash ? "/" : "", subdir, fname);
    else
        snprintf(path, total, "%s%s%s", dir, need_slash ? "/" : "", fname);
    return path;
}

FileNameNode *
PDC_offline_checkpoint_discover(const char *path)
{
    FileNameNode * head = NULL;
    FileNameNode * tail = NULL;
    DIR *          d;
    struct dirent *dir;
    struct dirent *direc;

    if (path == NULL)
        return NULL;

    d = opendir(path);
    if (d) {
        while ((dir = readdir(d)) != NULL) {
            if (strcmp(dir->d_name, ".") == 0 || strcmp(dir->d_name, "..") == 0)
                continue;

            /* Rank subdirectory: <path>/<rank>/metadata_checkpoint.* */
            if (strchr(dir->d_name, '.') == NULL) {
                char tmp[4096];
                DIR *d1;
                int  n = snprintf(tmp, sizeof(tmp), "%s/%s", path, dir->d_name);
                if (n < 0 || (size_t)n >= sizeof(tmp))
                    continue;
                d1 = opendir(tmp);
                if (d1 == NULL)
                    continue;
                while ((direc = readdir(d1)) != NULL) {
                    if (strstr(direc->d_name, "metadata_checkpoint.") != NULL) {
                        char *full_path = join_checkpoint_path(path, dir->d_name, direc->d_name);
                        if (full_path)
                            append_file_node(&head, &tail, full_path);
                    }
                }
                closedir(d1);
            }

            /* Checkpoint file directly under the given directory */
            if (strstr(dir->d_name, "metadata_checkpoint.") != NULL) {
                char *full_path = join_checkpoint_path(path, NULL, dir->d_name);
                if (full_path)
                    append_file_node(&head, &tail, full_path);
            }
        }
        closedir(d);
    }
    else if (path_is_regular_file(path)) {
        size_t path_len  = strlen(path) + 1;
        char * full_path = (char *)malloc(path_len);
        if (full_path) {
            memcpy(full_path, path, path_len);
            append_file_node(&head, &tail, full_path);
        }
    }

    return head;
}

void
PDC_offline_checkpoint_free_file_list(FileNameNode *head)
{
    while (head != NULL) {
        FileNameNode *next = head->next;
        free(head->file_name);
        free(head);
        head = next;
    }
}

static void
insert_metadata_sorted(MetadataNode **head, MetadataNode *new_node)
{
    if (*head == NULL) {
        *head = new_node;
        return;
    }

    MetadataNode *cur  = *head;
    MetadataNode *prev = NULL;
    while (cur != NULL) {
        if (cur->metadata_ptr->obj_id > new_node->metadata_ptr->obj_id) {
            if (prev == NULL) {
                new_node->next = *head;
                *head          = new_node;
            }
            else {
                new_node->next = cur;
                prev->next     = new_node;
            }
            return;
        }
        prev = cur;
        cur  = cur->next;
    }
    prev->next = new_node;
}

static MetadataNode *
find_metadata_node(MetadataNode *head, uint64_t obj_id)
{
    while (head != NULL) {
        if (head->metadata_ptr->obj_id == obj_id)
            return head;
        head = head->next;
    }
    return NULL;
}

static void
free_obj_metadata_pkg(pdc_obj_metadata_pkg *pkg)
{
    while (pkg != NULL) {
        pdc_obj_metadata_pkg *   next_pkg = pkg->next;
        pdc_region_metadata_pkg *region   = pkg->regions;
        while (region != NULL) {
            pdc_region_metadata_pkg *next_region = region->next;
            free(region->reg_offset);
            free(region);
            region = next_region;
        }
        free(pkg);
        pkg = next_pkg;
    }
}

static void
free_transforms(TransformNode *head)
{
    while (head != NULL) {
        TransformNode *next = head->next;
        while (head->regions != NULL) {
            TransformRegionNode *next_region = head->regions->next;
            free(head->regions->cur_state);
            free(head->regions->client_state);
            free(head->regions->store_state);
            free(head->regions);
            head->regions = next_region;
        }
        while (head->params != NULL) {
            TransformParamNode *next_param = head->params->next;
            free(head->params->owner_name);
            free(head->params);
            head->params = next_param;
        }
        free(head->json_filepath);
        free(head);
        head = next;
    }
}

static void
free_kvtag_list(pdc_kvtag_list_t *head)
{
    pdc_kvtag_list_t *elt, *tmp;
    DL_FOREACH_SAFE(head, elt, tmp)
    {
        DL_DELETE(head, elt);
        if (elt->kvtag) {
            free((void *)elt->kvtag->name);
            free(elt->kvtag->value);
            free(elt->kvtag);
        }
        free(elt);
    }
}

static void
free_storage_regions(region_list_t *head)
{
    region_list_t *elt, *tmp;
    DL_FOREACH_SAFE(head, elt, tmp)
    {
        DL_DELETE(head, elt);
        if (elt->region_hist) {
            free(elt->region_hist->range);
            free(elt->region_hist->bin);
            free(elt->region_hist);
        }
        free(elt);
    }
}

void
PDC_offline_checkpoint_free_metadata(MetadataNode *head)
{
    while (head != NULL) {
        MetadataNode *next = head->next;
        RegionNode *  region_node;

        if (head->metadata_ptr) {
            free_kvtag_list(head->metadata_ptr->kvtag_list_head);
            free_storage_regions(head->metadata_ptr->storage_region_list_head);
            free(head->metadata_ptr);
        }

        region_node = head->region_list_head;
        while (region_node != NULL) {
            RegionNode *next_region = region_node->next;
            free(region_node->region_list);
            free(region_node);
            region_node = next_region;
        }

        if (head->obj_metadata_pkg)
            free_obj_metadata_pkg(head->obj_metadata_pkg);

        free_transforms(head->transform_list_head);

        free(head);
        head = next;
    }
}

static perr_t
load_transfer_query(BULKI *transfer_query_bulki, MetadataNode *metadata_head)
{
    BULKI_Entity *         objects_array;
    BULKI_Entity_Iterator *obj_iter;

    if (transfer_query_bulki == NULL)
        return SUCCEED;

    objects_array = BULKI_get(transfer_query_bulki, BULKI_singleton_ENTITY("objects", PDC_STRING));
    if (objects_array == NULL || objects_array->pdc_type != PDC_BULKI)
        return SUCCEED;

    obj_iter = Bent_iterator_init(objects_array, NULL, PDC_BULKI);
    while (Bent_iterator_has_next_BULKI(obj_iter)) {
        BULKI *               obj_bulki = Bent_iterator_next_BULKI(obj_iter);
        pdc_obj_metadata_pkg *obj_pkg;
        BULKI_Entity *        obj_id_ent;
        BULKI_Entity *        ndim_ent;
        BULKI_Entity *        regions_array;
        MetadataNode *        wanted;
        int                   ndim;

        obj_pkg = (pdc_obj_metadata_pkg *)calloc(1, sizeof(pdc_obj_metadata_pkg));
        if (obj_pkg == NULL)
            return FAIL;

        obj_id_ent = BULKI_get(obj_bulki, BULKI_singleton_ENTITY("obj_id", PDC_STRING));
        if (obj_id_ent == NULL || obj_id_ent->data == NULL) {
            free(obj_pkg);
            continue;
        }
        memcpy(&obj_pkg->obj_id, obj_id_ent->data, sizeof(uint64_t));

        ndim_ent = BULKI_get(obj_bulki, BULKI_singleton_ENTITY("ndim", PDC_STRING));
        if (ndim_ent == NULL || ndim_ent->data == NULL) {
            free(obj_pkg);
            return FAIL;
        }
        memcpy(&ndim, ndim_ent->data, sizeof(int));
        if (ndim <= 0 || ndim > DIM_MAX) {
            free(obj_pkg);
            return FAIL;
        }
        obj_pkg->ndim = ndim;

        regions_array = BULKI_get(obj_bulki, BULKI_singleton_ENTITY("regions", PDC_STRING));
        if (regions_array != NULL && regions_array->pdc_type == PDC_BULKI) {
            BULKI_Entity_Iterator *region_iter = Bent_iterator_init(regions_array, NULL, PDC_BULKI);
            while (Bent_iterator_has_next_BULKI(region_iter)) {
                BULKI *                  region_bulki = Bent_iterator_next_BULKI(region_iter);
                pdc_region_metadata_pkg *region_pkg;
                BULKI_Entity *           server_id_ent;
                BULKI_Entity *           offset_size_ent;

                region_pkg = (pdc_region_metadata_pkg *)calloc(1, sizeof(pdc_region_metadata_pkg));
                if (region_pkg == NULL) {
                    free_obj_metadata_pkg(obj_pkg);
                    return FAIL;
                }
                region_pkg->reg_offset = (uint64_t *)malloc(sizeof(uint64_t) * (size_t)ndim * 2);
                if (region_pkg->reg_offset == NULL) {
                    free(region_pkg);
                    free_obj_metadata_pkg(obj_pkg);
                    return FAIL;
                }
                region_pkg->reg_size = region_pkg->reg_offset + ndim;

                server_id_ent = BULKI_get(region_bulki, BULKI_singleton_ENTITY("data_server_id", PDC_STRING));
                if (server_id_ent == NULL || server_id_ent->data == NULL) {
                    free(region_pkg->reg_offset);
                    free(region_pkg);
                    free_obj_metadata_pkg(obj_pkg);
                    return FAIL;
                }
                memcpy(&region_pkg->data_server_id, server_id_ent->data, sizeof(uint32_t));

                offset_size_ent =
                    BULKI_get(region_bulki, BULKI_singleton_ENTITY("reg_offset_size", PDC_STRING));
                if (offset_size_ent == NULL || offset_size_ent->data == NULL ||
                    (size_t)offset_size_ent->count != (size_t)ndim * 2) {
                    free(region_pkg->reg_offset);
                    free(region_pkg);
                    free_obj_metadata_pkg(obj_pkg);
                    return FAIL;
                }
                memcpy(region_pkg->reg_offset, offset_size_ent->data, sizeof(uint64_t) * (size_t)ndim * 2);

                if (obj_pkg->regions == NULL) {
                    obj_pkg->regions     = region_pkg;
                    obj_pkg->regions_end = region_pkg;
                }
                else {
                    obj_pkg->regions_end->next = region_pkg;
                    obj_pkg->regions_end       = region_pkg;
                }
            }
        }

        wanted = find_metadata_node(metadata_head, obj_pkg->obj_id);
        if (wanted != NULL) {
            if (wanted->obj_metadata_pkg != NULL)
                free_obj_metadata_pkg(wanted->obj_metadata_pkg);
            wanted->obj_metadata_pkg = obj_pkg;
        }
        else {
            free_obj_metadata_pkg(obj_pkg);
        }
    }

    return SUCCEED;
}

/* Value of key if it has the expected type and at least min_count elements, else NULL */
static BULKI_Entity *
get_typed(BULKI *bulki, char *key, pdc_c_var_type_t type, pdc_c_var_class_t class, uint64_t min_count)
{
    BULKI_Entity *key_ent = BULKI_singleton_ENTITY(key, PDC_STRING);
    BULKI_Entity *value   = BULKI_get(bulki, key_ent);

    BULKI_Entity_free(key_ent, 1);
    if (value == NULL || value->pdc_type != type || value->pdc_class != class || value->count < min_count ||
        (min_count > 0 && value->data == NULL)) {
        LOG_ERROR("Missing or invalid \"%s\" in transformation checkpoint\n", key);
        return NULL;
    }
    return value;
}

static int
get_uint64(BULKI *bulki, char *key, pdc_c_var_class_t class, uint64_t *out, uint64_t count)
{
    BULKI_Entity *value = get_typed(bulki, key, PDC_UINT64, class, count);

    if (value == NULL)
        return 0;
    memcpy(out, value->data, count * sizeof(uint64_t));
    return 1;
}

static char *
get_str(BULKI *bulki, char *key)
{
    BULKI_Entity *value = get_typed(bulki, key, PDC_STRING, PDC_CLS_ITEM, 1);

    return value ? strdup((char *)value->data) : NULL;
}

static perr_t
load_transform_regions(BULKI_Entity *mappings, TransformNode *transform)
{
    TransformRegionNode **tail = &transform->regions;
    uint64_t              i;

    for (i = 0; i < mappings->count; i++) {
        BULKI *              item   = BULKI_ENTITY_get_BULKI(mappings, i);
        TransformRegionNode *region = (TransformRegionNode *)calloc(1, sizeof(TransformRegionNode));

        if (region == NULL)
            return FAIL;
        *tail = region;
        tail  = &region->next;

        region->cur_state    = get_str(item, "cur_state");
        region->client_state = get_str(item, "client_state");
        region->store_state  = get_str(item, "store_state");
        if (region->cur_state == NULL || region->client_state == NULL || region->store_state == NULL ||
            !get_uint64(item, "conceptual_ndim", PDC_CLS_ITEM, &region->conceptual_ndim, 1) ||
            !get_uint64(item, "conceptual_type", PDC_CLS_ITEM, &region->conceptual_type, 1) ||
            !get_uint64(item, "conceptual_offset", PDC_CLS_ARRAY, region->conceptual_offset,
                        PDC_OFFLINE_CHECKPOINT_DIM_MAX) ||
            !get_uint64(item, "conceptual_size", PDC_CLS_ARRAY, region->conceptual_size,
                        PDC_OFFLINE_CHECKPOINT_DIM_MAX) ||
            !get_uint64(item, "actual_ndim", PDC_CLS_ITEM, &region->actual_ndim, 1) ||
            !get_uint64(item, "actual_type", PDC_CLS_ITEM, &region->actual_type, 1) ||
            !get_uint64(item, "actual_size", PDC_CLS_ARRAY, region->actual_size,
                        PDC_OFFLINE_CHECKPOINT_DIM_MAX) ||
            region->conceptual_ndim > PDC_OFFLINE_CHECKPOINT_DIM_MAX ||
            region->actual_ndim > PDC_OFFLINE_CHECKPOINT_DIM_MAX)
            return FAIL;
    }
    return SUCCEED;
}

static perr_t
load_transform_params(BULKI_Entity *owners, int is_state, TransformNode *transform)
{
    TransformParamNode **tail = &transform->params;
    uint64_t             i, j;

    while (*tail != NULL)
        tail = &(*tail)->next;

    for (i = 0; i < owners->count; i++) {
        BULKI *       owner  = BULKI_ENTITY_get_BULKI(owners, i);
        BULKI_Entity *params = get_typed(owner, "params", PDC_BULKI, PDC_CLS_ARRAY, 0);

        if (params == NULL)
            return FAIL;
        for (j = 0; j < params->count; j++) {
            BULKI *             item  = BULKI_ENTITY_get_BULKI(params, j);
            TransformParamNode *param = (TransformParamNode *)calloc(1, sizeof(TransformParamNode));

            if (param == NULL)
                return FAIL;
            *tail = param;
            tail  = &param->next;

            param->is_state   = is_state;
            param->owner_name = get_str(owner, "name");
            if (param->owner_name == NULL ||
                !get_uint64(item, "flat_conceptual_offset", PDC_CLS_ITEM, &param->flat_conceptual_offset,
                            1) ||
                !get_uint64(item, "size", PDC_CLS_ITEM, &param->size, 1))
                return FAIL;
        }
    }
    return SUCCEED;
}

/**
 * Appends the "transformations" entry (layout: PDCtf_checkpoint in pdc_tf_server.h) to *list.
 * The graph JSON files are not opened, so this works on checkpoints copied from another machine.
 */
static perr_t
load_transformations(BULKI_Entity *transformations, TransformNode **list)
{
    TransformNode **tail = list;
    uint64_t        i;

    while (*tail != NULL)
        tail = &(*tail)->next;

    for (i = 0; i < transformations->count; i++) {
        BULKI *        item      = BULKI_ENTITY_get_BULKI(transformations, i);
        TransformNode *transform = (TransformNode *)calloc(1, sizeof(TransformNode));
        BULKI_Entity * mappings;
        BULKI_Entity * functions;
        BULKI_Entity * states;

        if (transform == NULL)
            return FAIL;
        *tail = transform;
        tail  = &transform->next;

        transform->json_filepath = get_str(item, "json_filepath");
        mappings                 = get_typed(item, "region_mappings", PDC_BULKI, PDC_CLS_ARRAY, 0);
        functions                = get_typed(item, "functions", PDC_BULKI, PDC_CLS_ARRAY, 0);
        states                   = get_typed(item, "states", PDC_BULKI, PDC_CLS_ARRAY, 0);
        if (transform->json_filepath == NULL || mappings == NULL || functions == NULL || states == NULL ||
            !get_uint64(item, "obj_id", PDC_CLS_ITEM, &transform->obj_id, 1) ||
            load_transform_regions(mappings, transform) != SUCCEED ||
            load_transform_params(functions, 0, transform) != SUCCEED ||
            load_transform_params(states, 1, transform) != SUCCEED)
            return FAIL;
    }
    return SUCCEED;
}

static perr_t
load_one_checkpoint_file(const char *filename, MetadataNode **metadata_head, TransformNode **transforms,
                         pdc_offline_checkpoint_stats_t *stats)
{
    FILE *        file = NULL;
    BULKI *       checkpoint_bulki;
    BULKI_Entity *version_entity;
    BULKI_Entity *expected_version;
    BULKI_Entity *containers_array;
    BULKI_Entity *metadata_entries_array;
    BULKI_Entity *dataserver_regions_array;
    BULKI_Entity *transfer_query_ent;
    BULKI_Entity *transformations_array;
    int           equal;

    file = fopen(filename, "rb");
    if (file == NULL) {
        LOG_ERROR("Checkpoint file open FAILED [%s]\n", filename);
        return FAIL;
    }

    checkpoint_bulki = BULKI_deserialize_from_file(file);
    file             = NULL;
    if (checkpoint_bulki == NULL) {
        LOG_ERROR("Failed to deserialize checkpoint file [%s]\n", filename);
        return FAIL;
    }

    version_entity = BULKI_get(checkpoint_bulki, BULKI_singleton_ENTITY("version_number", PDC_STRING));
    if (version_entity == NULL) {
        LOG_ERROR("Missing version_number in checkpoint [%s]\n", filename);
        BULKI_free(checkpoint_bulki, 1);
        return FAIL;
    }
    expected_version = BULKI_ENTITY(PDC_CHECKPOINT_MAGIC_CURRENT, 1, PDC_STRING, PDC_CLS_ITEM);
    equal            = BULKI_Entity_equal(version_entity, expected_version);
    BULKI_Entity_free(expected_version, 1);
    if (!equal) {
        LOG_ERROR("Checkpoint version mismatch in [%s]: expected '%s'\n", filename,
                  PDC_CHECKPOINT_MAGIC_CURRENT);
        BULKI_free(checkpoint_bulki, 1);
        return FAIL;
    }

    containers_array = BULKI_get(checkpoint_bulki, BULKI_singleton_ENTITY("containers", PDC_STRING));
    if (containers_array != NULL && containers_array->pdc_type == PDC_BULKI)
        stats->n_cont += containers_array->count;

    metadata_entries_array =
        BULKI_get(checkpoint_bulki, BULKI_singleton_ENTITY("metadata_entries", PDC_STRING));
    if (metadata_entries_array != NULL && metadata_entries_array->pdc_type == PDC_BULKI) {
        BULKI_Entity_Iterator *entry_iter = Bent_iterator_init(metadata_entries_array, NULL, PDC_BULKI);

        while (Bent_iterator_has_next_BULKI(entry_iter)) {
            BULKI *       hash_entry = Bent_iterator_next_BULKI(entry_iter);
            BULKI_Entity *n_obj_ent  = BULKI_get(hash_entry, BULKI_singleton_ENTITY("n_obj", PDC_STRING));
            BULKI_Entity *metadata_objs_array;
            int           count;
            int           i = 0;

            if (n_obj_ent == NULL || n_obj_ent->data == NULL) {
                BULKI_free(checkpoint_bulki, 1);
                return FAIL;
            }
            memcpy(&count, n_obj_ent->data, sizeof(int));
            if (count <= 0 || count > PDC_OFFLINE_CHECKPOINT_MAX_METADATA_COUNT) {
                BULKI_free(checkpoint_bulki, 1);
                return FAIL;
            }

            metadata_objs_array =
                BULKI_get(hash_entry, BULKI_singleton_ENTITY("metadata_objects", PDC_STRING));
            if (metadata_objs_array == NULL || metadata_objs_array->pdc_type != PDC_BULKI)
                continue;

            {
                BULKI_Entity_Iterator *obj_iter = Bent_iterator_init(metadata_objs_array, NULL, PDC_BULKI);
                while (Bent_iterator_has_next_BULKI(obj_iter) && i < count) {
                    BULKI *         metadata_obj = Bent_iterator_next_BULKI(obj_iter);
                    BULKI_Entity *  metadata_ent;
                    BULKI_Entity *  kvtags_array;
                    BULKI_Entity *  regions_array;
                    pdc_metadata_t *metadata;
                    MetadataNode *  new_node;

                    metadata_ent = BULKI_get(metadata_obj, BULKI_singleton_ENTITY("metadata", PDC_STRING));
                    if (metadata_ent == NULL || metadata_ent->data == NULL) {
                        BULKI_free(checkpoint_bulki, 1);
                        return FAIL;
                    }

                    metadata = (pdc_metadata_t *)calloc(1, sizeof(pdc_metadata_t));
                    if (metadata == NULL) {
                        BULKI_free(checkpoint_bulki, 1);
                        return FAIL;
                    }
                    memcpy(metadata, metadata_ent->data, sizeof(pdc_metadata_t));
                    metadata->storage_region_list_head       = NULL;
                    metadata->region_lock_head               = NULL;
                    metadata->region_map_head                = NULL;
                    metadata->region_buf_map_head            = NULL;
                    metadata->bloom                          = NULL;
                    metadata->prev                           = NULL;
                    metadata->next                           = NULL;
                    metadata->kvtag_list_head                = NULL;
                    metadata->all_storage_region_distributed = 0;

                    kvtags_array = BULKI_get(metadata_obj, BULKI_singleton_ENTITY("kvtags", PDC_STRING));
                    if (kvtags_array != NULL && kvtags_array->pdc_type == PDC_BULKI) {
                        BULKI_Entity_Iterator *kvtag_iter = Bent_iterator_init(kvtags_array, NULL, PDC_BULKI);
                        while (Bent_iterator_has_next_BULKI(kvtag_iter)) {
                            BULKI *           kvtag_entry = Bent_iterator_next_BULKI(kvtag_iter);
                            pdc_kvtag_list_t *kvtag_list;
                            BULKI_Entity *    key_ent;
                            BULKI_Entity *    size_ent;
                            BULKI_Entity *    type_ent;
                            BULKI_Entity *    value_ent;
                            int               key_len;
                            uint32_t          kv_size;

                            kvtag_list = (pdc_kvtag_list_t *)calloc(1, sizeof(pdc_kvtag_list_t));
                            if (kvtag_list == NULL) {
                                free(metadata);
                                BULKI_free(checkpoint_bulki, 1);
                                return FAIL;
                            }
                            kvtag_list->kvtag = (pdc_kvtag_t *)malloc(sizeof(pdc_kvtag_t));
                            if (kvtag_list->kvtag == NULL) {
                                free(kvtag_list);
                                free(metadata);
                                BULKI_free(checkpoint_bulki, 1);
                                return FAIL;
                            }

                            key_ent = BULKI_get(kvtag_entry, BULKI_singleton_ENTITY("key", PDC_STRING));
                            if (key_ent == NULL || key_ent->data == NULL) {
                                free(kvtag_list->kvtag);
                                free(kvtag_list);
                                free(metadata);
                                BULKI_free(checkpoint_bulki, 1);
                                return FAIL;
                            }
                            key_len = (int)strlen((char *)key_ent->data) + 1;
                            if (key_len <= 0 || key_len > PDC_OFFLINE_CHECKPOINT_MAX_KVTAG_KEY_LEN) {
                                free(kvtag_list->kvtag);
                                free(kvtag_list);
                                free(metadata);
                                BULKI_free(checkpoint_bulki, 1);
                                return FAIL;
                            }
                            kvtag_list->kvtag->name = malloc((size_t)key_len);
                            memcpy((void *)kvtag_list->kvtag->name, key_ent->data, (size_t)key_len);

                            size_ent = BULKI_get(kvtag_entry, BULKI_singleton_ENTITY("size", PDC_STRING));
                            if (size_ent == NULL || size_ent->data == NULL) {
                                free((void *)kvtag_list->kvtag->name);
                                free(kvtag_list->kvtag);
                                free(kvtag_list);
                                free(metadata);
                                BULKI_free(checkpoint_bulki, 1);
                                return FAIL;
                            }
                            memcpy(&kv_size, size_ent->data, sizeof(uint32_t));
                            if (kv_size == 0 || kv_size > PDC_OFFLINE_CHECKPOINT_MAX_KVTAG_SIZE) {
                                free((void *)kvtag_list->kvtag->name);
                                free(kvtag_list->kvtag);
                                free(kvtag_list);
                                free(metadata);
                                BULKI_free(checkpoint_bulki, 1);
                                return FAIL;
                            }
                            kvtag_list->kvtag->size = kv_size;

                            type_ent = BULKI_get(kvtag_entry, BULKI_singleton_ENTITY("type", PDC_STRING));
                            if (type_ent == NULL || type_ent->data == NULL) {
                                free((void *)kvtag_list->kvtag->name);
                                free(kvtag_list->kvtag);
                                free(kvtag_list);
                                free(metadata);
                                BULKI_free(checkpoint_bulki, 1);
                                return FAIL;
                            }
                            memcpy(&kvtag_list->kvtag->type, type_ent->data, sizeof(int8_t));

                            value_ent = BULKI_get(kvtag_entry, BULKI_singleton_ENTITY("value", PDC_STRING));
                            if (value_ent == NULL || value_ent->data == NULL || value_ent->count != kv_size) {
                                free((void *)kvtag_list->kvtag->name);
                                free(kvtag_list->kvtag);
                                free(kvtag_list);
                                free(metadata);
                                BULKI_free(checkpoint_bulki, 1);
                                return FAIL;
                            }
                            kvtag_list->kvtag->value = malloc((size_t)kv_size);
                            memcpy(kvtag_list->kvtag->value, value_ent->data, (size_t)kv_size);

                            DL_APPEND(metadata->kvtag_list_head, kvtag_list);
                        }
                    }

                    regions_array = BULKI_get(metadata_obj, BULKI_singleton_ENTITY("regions", PDC_STRING));
                    if (regions_array != NULL && regions_array->pdc_type == PDC_BULKI) {
                        int                    n_region = regions_array->count;
                        BULKI_Entity_Iterator *region_iter;

                        if (n_region < 0 || n_region > PDC_OFFLINE_CHECKPOINT_MAX_REGION_COUNT) {
                            free(metadata);
                            BULKI_free(checkpoint_bulki, 1);
                            return FAIL;
                        }
                        stats->n_region += n_region;
                        region_iter = Bent_iterator_init(regions_array, NULL, PDC_BULKI);
                        while (Bent_iterator_has_next_BULKI(region_iter)) {
                            BULKI *        region_entry = Bent_iterator_next_BULKI(region_iter);
                            region_list_t *region_list;
                            BULKI_Entity * region_ent;
                            BULKI_Entity * has_hist_ent;
                            int            has_hist = 0;

                            region_list = (region_list_t *)malloc(sizeof(region_list_t));
                            if (region_list == NULL) {
                                free(metadata);
                                BULKI_free(checkpoint_bulki, 1);
                                return FAIL;
                            }
                            region_ent =
                                BULKI_get(region_entry, BULKI_singleton_ENTITY("region", PDC_STRING));
                            if (region_ent == NULL || region_ent->data == NULL) {
                                free(region_list);
                                free(metadata);
                                BULKI_free(checkpoint_bulki, 1);
                                return FAIL;
                            }
                            memcpy(region_list, region_ent->data, sizeof(region_list_t));
                            region_list->region_hist = NULL;
                            region_list->buf         = NULL;
                            region_list->prev        = NULL;
                            region_list->next        = NULL;
                            region_list->meta        = metadata;

                            has_hist_ent =
                                BULKI_get(region_entry, BULKI_singleton_ENTITY("has_hist", PDC_STRING));
                            if (has_hist_ent != NULL && has_hist_ent->data != NULL)
                                memcpy(&has_hist, has_hist_ent->data, sizeof(int));

                            if (has_hist == 1) {
                                BULKI_Entity *histogram_ent =
                                    BULKI_get(region_entry, BULKI_singleton_ENTITY("histogram", PDC_STRING));
                                if (histogram_ent != NULL && histogram_ent->pdc_type == PDC_BULKI) {
                                    BULKI *       histogram = (BULKI *)histogram_ent->data;
                                    BULKI_Entity *dtype_ent;
                                    BULKI_Entity *nbin_ent;
                                    BULKI_Entity *range_ent;
                                    BULKI_Entity *bin_ent;
                                    BULKI_Entity *incr_ent;
                                    int           nbin;

                                    region_list->region_hist =
                                        (pdc_histogram_t *)malloc(sizeof(pdc_histogram_t));
                                    if (region_list->region_hist == NULL) {
                                        free(region_list);
                                        free(metadata);
                                        BULKI_free(checkpoint_bulki, 1);
                                        return FAIL;
                                    }
                                    memset(region_list->region_hist, 0, sizeof(pdc_histogram_t));

                                    dtype_ent =
                                        BULKI_get(histogram, BULKI_singleton_ENTITY("dtype", PDC_STRING));
                                    nbin_ent =
                                        BULKI_get(histogram, BULKI_singleton_ENTITY("nbin", PDC_STRING));
                                    range_ent =
                                        BULKI_get(histogram, BULKI_singleton_ENTITY("range", PDC_STRING));
                                    bin_ent = BULKI_get(histogram, BULKI_singleton_ENTITY("bin", PDC_STRING));
                                    incr_ent =
                                        BULKI_get(histogram, BULKI_singleton_ENTITY("incr", PDC_STRING));
                                    if (dtype_ent == NULL || nbin_ent == NULL || range_ent == NULL ||
                                        bin_ent == NULL || incr_ent == NULL) {
                                        free(region_list->region_hist);
                                        free(region_list);
                                        free(metadata);
                                        BULKI_free(checkpoint_bulki, 1);
                                        return FAIL;
                                    }
                                    memcpy(&region_list->region_hist->dtype, dtype_ent->data, sizeof(int));
                                    memcpy(&nbin, nbin_ent->data, sizeof(int));
                                    if (nbin <= 0 || nbin > PDC_OFFLINE_CHECKPOINT_MAX_HIST_NBIN) {
                                        free(region_list->region_hist);
                                        free(region_list);
                                        free(metadata);
                                        BULKI_free(checkpoint_bulki, 1);
                                        return FAIL;
                                    }
                                    region_list->region_hist->nbin = nbin;
                                    region_list->region_hist->range =
                                        (double *)malloc(sizeof(double) * (size_t)nbin * 2);
                                    region_list->region_hist->bin =
                                        (uint64_t *)malloc(sizeof(uint64_t) * (size_t)nbin);
                                    memcpy(region_list->region_hist->range, range_ent->data,
                                           sizeof(double) * (size_t)nbin * 2);
                                    memcpy(region_list->region_hist->bin, bin_ent->data,
                                           sizeof(uint64_t) * (size_t)nbin);
                                    memcpy(&region_list->region_hist->incr, incr_ent->data, sizeof(double));
                                }
                            }

                            DL_APPEND(metadata->storage_region_list_head, region_list);
                        }
                    }

                    new_node = (MetadataNode *)calloc(1, sizeof(MetadataNode));
                    if (new_node == NULL) {
                        free_kvtag_list(metadata->kvtag_list_head);
                        free_storage_regions(metadata->storage_region_list_head);
                        free(metadata);
                        BULKI_free(checkpoint_bulki, 1);
                        return FAIL;
                    }
                    new_node->metadata_ptr = metadata;
                    insert_metadata_sorted(metadata_head, new_node);
                    stats->n_obj++;
                    i++;
                }
            }
        }
    }

    dataserver_regions_array =
        BULKI_get(checkpoint_bulki, BULKI_singleton_ENTITY("dataserver_regions", PDC_STRING));
    if (dataserver_regions_array != NULL && dataserver_regions_array->pdc_type == PDC_BULKI) {
        BULKI_Entity_Iterator *ds_iter = Bent_iterator_init(dataserver_regions_array, NULL, PDC_BULKI);
        while (Bent_iterator_has_next_BULKI(ds_iter)) {
            BULKI *       dataserver_obj = Bent_iterator_next_BULKI(ds_iter);
            BULKI_Entity *obj_id_ent;
            BULKI_Entity *ds_regions_array;
            uint64_t      obj_id;
            MetadataNode *wanted;

            obj_id_ent = BULKI_get(dataserver_obj, BULKI_singleton_ENTITY("obj_id", PDC_STRING));
            if (obj_id_ent == NULL || obj_id_ent->data == NULL) {
                BULKI_free(checkpoint_bulki, 1);
                return FAIL;
            }
            memcpy(&obj_id, obj_id_ent->data, sizeof(uint64_t));
            wanted = find_metadata_node(*metadata_head, obj_id);

            ds_regions_array = BULKI_get(dataserver_obj, BULKI_singleton_ENTITY("regions", PDC_STRING));
            if (wanted != NULL && ds_regions_array != NULL && ds_regions_array->pdc_type == PDC_BULKI) {
                BULKI_Entity_Iterator *ds_region_iter = Bent_iterator_init(ds_regions_array, NULL, PDC_BULKI);
                RegionNode *           cur_region     = wanted->region_list_head;
                while (cur_region != NULL && cur_region->next != NULL)
                    cur_region = cur_region->next;

                while (Bent_iterator_has_next_BULKI(ds_region_iter)) {
                    BULKI *        ds_region = Bent_iterator_next_BULKI(ds_region_iter);
                    BULKI_Entity * region_ent;
                    region_list_t *region_list;
                    RegionNode *   new_region_node;

                    region_ent = BULKI_get(ds_region, BULKI_singleton_ENTITY("region", PDC_STRING));
                    if (region_ent == NULL || region_ent->data == NULL) {
                        BULKI_free(checkpoint_bulki, 1);
                        return FAIL;
                    }
                    region_list = (region_list_t *)malloc(sizeof(region_list_t));
                    if (region_list == NULL) {
                        BULKI_free(checkpoint_bulki, 1);
                        return FAIL;
                    }
                    memcpy(region_list, region_ent->data, sizeof(region_list_t));
                    region_list->region_hist = NULL;
                    region_list->buf         = NULL;
                    region_list->prev        = NULL;
                    region_list->next        = NULL;

                    new_region_node = (RegionNode *)calloc(1, sizeof(RegionNode));
                    if (new_region_node == NULL) {
                        free(region_list);
                        BULKI_free(checkpoint_bulki, 1);
                        return FAIL;
                    }
                    new_region_node->region_list = region_list;
                    if (cur_region == NULL) {
                        wanted->region_list_head = new_region_node;
                        cur_region               = new_region_node;
                    }
                    else {
                        cur_region->next = new_region_node;
                        cur_region       = new_region_node;
                    }
                }
            }
        }
    }

    transfer_query_ent = BULKI_get(checkpoint_bulki, BULKI_singleton_ENTITY("transfer_query", PDC_STRING));
    if (transfer_query_ent != NULL && transfer_query_ent->pdc_type == PDC_BULKI) {
        if (load_transfer_query((BULKI *)transfer_query_ent->data, *metadata_head) != SUCCEED) {
            BULKI_free(checkpoint_bulki, 1);
            return FAIL;
        }
    }

    /* Absent in checkpoints written by servers without in-flight transformations */
    transformations_array =
        BULKI_get(checkpoint_bulki, BULKI_singleton_ENTITY("transformations", PDC_STRING));
    if (transformations_array != NULL && transformations_array->pdc_type == PDC_BULKI) {
        if (load_transformations(transformations_array, transforms) != SUCCEED) {
            LOG_ERROR("Invalid transformation data in checkpoint [%s]\n", filename);
            BULKI_free(checkpoint_bulki, 1);
            return FAIL;
        }
    }

    BULKI_free(checkpoint_bulki, 1);
    return SUCCEED;
}

perr_t
PDC_offline_checkpoint_load(FileNameNode *files, MetadataNode **metadata_head_out,
                            pdc_offline_checkpoint_stats_t *stats_out)
{
    MetadataNode *                 metadata_head = NULL;
    TransformNode *                transforms    = NULL;
    pdc_offline_checkpoint_stats_t stats;
    FileNameNode *                 cur;

    if (metadata_head_out == NULL)
        return FAIL;

    memset(&stats, 0, sizeof(stats));
    for (cur = files; cur != NULL; cur = cur->next) {
        if (load_one_checkpoint_file(cur->file_name, &metadata_head, &transforms, &stats) != SUCCEED) {
            free_transforms(transforms);
            PDC_offline_checkpoint_free_metadata(metadata_head);
            return FAIL;
        }
    }

    /* Only now are all objects known: the data server that transformed a region can be a different
     * rank, hence a different file, than the metadata server that owns the object. */
    while (transforms != NULL) {
        TransformNode * transform = transforms;
        MetadataNode *  wanted    = find_metadata_node(metadata_head, transform->obj_id);
        TransformNode **tail;

        transforms      = transform->next;
        transform->next = NULL;
        if (wanted == NULL) {
            LOG_WARNING("Transformation graph attached to unknown object %" PRIu64 "\n", transform->obj_id);
            free_transforms(transform);
            continue;
        }
        for (tail = &wanted->transform_list_head; *tail != NULL; tail = &(*tail)->next)
            ;
        *tail = transform;
    }

    *metadata_head_out = metadata_head;
    if (stats_out)
        *stats_out = stats;
    return SUCCEED;
}
