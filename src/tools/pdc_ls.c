#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <regex.h>
#include <time.h>
#include <sys/stat.h>
#include <sys/types.h>

#include "pdc.h"
#include "pdc_client_server_common.h"
#include "pdc_offline_checkpoint.h"
#include "pdc_server_metadata.h"
#include "cJSON.h"

const char *avail_args[] = {"-n", "-i", "-json", "-ln", "-li", "-s"};
const int   num_args     = 6;

typedef struct ArrayList {
    int    length;
    int    capacity;
    char **items;
} ArrayList;

ArrayList *
newList(void)
{
    char **    items = malloc(4 * sizeof(char *));
    ArrayList *list  = malloc(sizeof(ArrayList));
    list->length     = 0;
    list->capacity   = 4;
    list->items      = items;
    return list;
}

/* Check and expand list if needed */
void
check(ArrayList *list)
{
    if (list->length >= list->capacity) {
        list->capacity = list->capacity * 2;
        list->items    = realloc(list->items, list->capacity * sizeof(char *));
        if (list->items == NULL) {
            exit(1);
        }
    }
}

void
add(ArrayList *list, const char *s)
{
    check(list);
    list->items[list->length] = malloc(strlen(s) + 1);
    strcpy(list->items[list->length], s);
    list->length++;
}

int
is_arg(char *arg)
{
    for (int i = 0; i < num_args; i++) {
        if (strcmp(arg, avail_args[i]) == 0) {
            return 1;
        }
    }
    return 0;
}

int    pdc_server_rank_g = 0;
int    pdc_server_size_g = 1;
double total_mem_usage_g = 0.0;

static void pdc_ls(FileNameNode *file_name_node, int argc, char *argv[]);

int
main(int argc, char *argv[])
{
    FileNameNode *head;

    if (argc == 1) {
        LOG_JUST_PRINT(
            "Usage: ./pdc_ls pdc_checkpoint_directory/file [-n obj_name] [-i obj_id] [-json json_fname] "
            "[-ln (list all names)] [-ls (list all ids)] [-s (summary)]\n");
        return 0;
    }

    head = PDC_offline_checkpoint_discover(argv[1]);
    if (head == NULL) {
        LOG_ERROR("Unable to open/locate checkpoint file(s).\n");
        return -1;
    }

    pdc_ls(head, argc, argv);
    PDC_offline_checkpoint_free_file_list(head);
    return 0;
}

char *
get_data_type(int data_type)
{
    if (data_type == -1) {
        return "PDC_UNKNOWN";
    }
    char *result = get_enum_name_by_dtype(data_type);
    if (result == NULL) {
        return "NULL";
    }
    return result;
}

char *
get_data_loc_type(int data_loc_type)
{
    if (data_loc_type == 0) {
        return "PDC_NONE";
    }
    else if (data_loc_type == 1) {
        return "PDC_LUSTRE";
    }
    else if (data_loc_type == 2) {
        return "PDC_BB";
    }
    else if (data_loc_type == 3) {
        return "PDC_MEM";
    }
    else {
        return "NULL";
    }
}

static cJSON *
uint64_array_json(const uint64_t *values, uint64_t count)
{
    cJSON *arr = cJSON_CreateArray();

    for (uint64_t i = 0; i < count; i++)
        cJSON_AddItemToArray(arr, cJSON_CreateNumber((double)values[i]));
    return arr;
}

/* In-flight transformation graphs attached to an object, one entry per data server */
static cJSON *
transforms_json(const TransformNode *transform)
{
    cJSON *transforms = cJSON_CreateArray();

    for (; transform != NULL; transform = transform->next) {
        cJSON *entry   = cJSON_CreateObject();
        cJSON *regions = cJSON_CreateArray();
        cJSON *params  = cJSON_CreateArray();

        for (const TransformRegionNode *r = transform->regions; r != NULL; r = r->next) {
            cJSON *region = cJSON_CreateObject();
            cJSON_AddStringToObject(region, "cur_state", r->cur_state);
            cJSON_AddStringToObject(region, "client_state", r->client_state);
            cJSON_AddStringToObject(region, "store_state", r->store_state);
            cJSON_AddStringToObject(region, "data_type", get_data_type((int)r->conceptual_type));
            cJSON_AddItemToObject(region, "offset",
                                  uint64_array_json(r->conceptual_offset, r->conceptual_ndim));
            cJSON_AddItemToObject(region, "size", uint64_array_json(r->conceptual_size, r->conceptual_ndim));
            /* Shape of the transformed data in storage, unset until the region is first written */
            if (r->actual_ndim > 0) {
                cJSON_AddStringToObject(region, "stored_data_type", get_data_type((int)r->actual_type));
                cJSON_AddItemToObject(region, "stored_size",
                                      uint64_array_json(r->actual_size, r->actual_ndim));
            }
            cJSON_AddItemToArray(regions, region);
        }
        for (const TransformParamNode *p = transform->params; p != NULL; p = p->next) {
            cJSON *param = cJSON_CreateObject();
            cJSON_AddStringToObject(param, p->is_state ? "state" : "function", p->owner_name);
            cJSON_AddNumberToObject(param, "flat_offset", (double)p->flat_conceptual_offset);
            cJSON_AddNumberToObject(param, "num_bytes", (double)p->size);
            cJSON_AddItemToArray(params, param);
        }

        cJSON_AddStringToObject(entry, "graph", transform->json_filepath);
        cJSON_AddItemToObject(entry, "regions", regions);
        cJSON_AddItemToObject(entry, "params", params);
        cJSON_AddItemToArray(transforms, entry);
    }
    return transforms;
}

void
pdc_ls(FileNameNode *file_name_node, int argc, char *argv[])
{
    char *wanted_name      = NULL;
    int   wanted_id        = 0;
    char *output_file_name = NULL;
    int   list_names       = 0;
    int   list_ids         = 0;
    int   summary          = 0;

    int arg_index = 2;
    while (arg_index < argc) {
        if (is_arg(argv[arg_index]) == 0) {
            LOG_ERROR("Improperly formatted argument(s).\n");
            return;
        }
        if (strcmp(argv[arg_index], "-n") == 0) {
            arg_index++;
            wanted_name = argv[arg_index];
        }
        else if (strcmp(argv[arg_index], "-i") == 0) {
            arg_index++;
            wanted_id = atoi(argv[arg_index]);
        }
        else if (strcmp(argv[arg_index], "-json") == 0) {
            arg_index++;
            output_file_name = argv[arg_index];
        }
        else if (strcmp(argv[arg_index], "-ln") == 0) {
            list_names = 1;
        }
        else if (strcmp(argv[arg_index], "-li") == 0) {
            list_ids = 1;
        }
        else if (strcmp(argv[arg_index], "-s") == 0) {
            summary = 1;
        }
        arg_index++;
    }

    ArrayList *obj_names = NULL;
    ArrayList *obj_ids   = NULL;
    if (list_names) {
        obj_names = newList();
    }
    if (list_ids) {
        obj_ids = newList();
    }

    MetadataNode *                 metadata_head = NULL;
    pdc_offline_checkpoint_stats_t stats;
    FileNameNode *                 cur_file_node = file_name_node;
    struct stat                    attr;
    regex_t                        regex;
    int                            reti;

    memset(&stats, 0, sizeof(stats));

    while (cur_file_node != NULL) {
        char tbuf[26];
        stat(cur_file_node->file_name, &attr);
        ctime_r(&attr.st_mtime, tbuf);
        LOG_INFO("[INFO] File [%s] last modified at: %s", cur_file_node->file_name, tbuf);
        cur_file_node = cur_file_node->next;
    }

    if (PDC_offline_checkpoint_load(file_name_node, &metadata_head, &stats) != SUCCEED) {
        LOG_ERROR("Failed to load BULKI checkpoint metadata\n");
        return;
    }

    /* Create JSON */
    MetadataNode *  cur_m_node = metadata_head;
    RegionNode *    cur_r_node;
    pdc_metadata_t *cur_metadata;
    region_list_t * cur_region;
    char *          data_type;
    int             add_obj;
    cJSON *         cont_id_json     = NULL;
    cJSON *         cur_obj_json     = NULL;
    cJSON *         dim_arr_json     = NULL;
    cJSON *         region_arr_json  = NULL;
    cJSON *         region_info_json = NULL;
    cJSON *         count_arr_json   = NULL;
    cJSON *         start_arr_json   = NULL;
    cJSON *         output           = cJSON_CreateObject();
    int             prev_cont_id     = -1;
    char            buf[1024];

    while (cur_m_node != NULL) {
        cur_metadata = cur_m_node->metadata_ptr;
        if (prev_cont_id != cur_metadata->cont_id) {
            cont_id_json = cJSON_CreateArray();
            sprintf(buf, "cont_id: %d", cur_metadata->cont_id);
            cJSON_AddItemToObject(output, buf, cont_id_json);
        }
        add_obj = 1;
        if (wanted_name && wanted_id) {
            int matched_name = 0;
            int matched_id   = 0;
            reti             = regcomp(&regex, wanted_name, 0);
            if (reti) {
                if (strcmp(wanted_name, cur_metadata->obj_name) == 0) {
                    matched_name = 1;
                }
            }
            else {
                reti = regexec(&regex, cur_metadata->obj_name, 0, NULL, 0);
                if (!reti) {
                    matched_name = 1;
                }
                regfree(&regex);
            }

            sprintf(buf, "%d", wanted_id);
            reti = regcomp(&regex, buf, 0);
            if (reti) {
                if (wanted_id == (int)cur_metadata->obj_id) {
                    matched_id = 1;
                }
            }
            else {
                sprintf(buf, "%llu", (unsigned long long)cur_metadata->obj_id);
                reti = regexec(&regex, buf, 0, NULL, 0);
                if (!reti) {
                    matched_id = 1;
                }
                regfree(&regex);
            }
            if (matched_name == 0 || matched_id == 0) {
                add_obj = 0;
            }
        }
        else if (wanted_name) {
            int matched_name = 0;
            reti             = regcomp(&regex, wanted_name, 0);
            if (reti) {
                if (strcmp(wanted_name, cur_metadata->obj_name) == 0) {
                    matched_name = 1;
                }
            }
            else {
                reti = regexec(&regex, cur_metadata->obj_name, 0, NULL, 0);
                if (!reti) {
                    matched_name = 1;
                }
                regfree(&regex);
            }
            add_obj = matched_name;
        }
        else if (wanted_id) {
            int matched_id = 0;
            sprintf(buf, "%d", wanted_id);
            reti = regcomp(&regex, buf, 0);
            if (reti) {
                if (wanted_id == (int)cur_metadata->obj_id) {
                    matched_id = 1;
                }
            }
            else {
                sprintf(buf, "%llu", (unsigned long long)cur_metadata->obj_id);
                reti = regexec(&regex, buf, 0, NULL, 0);
                if (!reti) {
                    matched_id = 1;
                }
                regfree(&regex);
            }
            add_obj = matched_id;
        }
        if (add_obj) {
            if (list_names) {
                add(obj_names, cur_metadata->obj_name);
            }
            if (list_ids) {
                sprintf(buf, "%llu", (unsigned long long)cur_metadata->obj_id);
                add(obj_ids, buf);
            }
            cur_obj_json = cJSON_CreateObject();
            cJSON_AddNumberToObject(cur_obj_json, "obj_id", (double)cur_metadata->obj_id);
            cJSON_AddStringToObject(cur_obj_json, "app_name", cur_metadata->app_name);
            cJSON_AddStringToObject(cur_obj_json, "obj_name", cur_metadata->obj_name);
            cJSON_AddNumberToObject(cur_obj_json, "user_id", cur_metadata->user_id);
            cJSON_AddStringToObject(cur_obj_json, "tags", cur_metadata->tags);
            data_type = get_data_type(cur_metadata->data_type);
            cJSON_AddStringToObject(cur_obj_json, "data_type", data_type);
            cJSON_AddNumberToObject(cur_obj_json, "num_dims", cur_metadata->ndim);
            int dims[cur_metadata->ndim > 0 ? cur_metadata->ndim : 1];
            for (int i = 0; i < (cur_metadata->ndim); i++) {
                dims[i] = (int)(cur_metadata->dims)[i];
            }
            dim_arr_json = cJSON_CreateIntArray(dims, cur_metadata->ndim);
            cJSON_AddItemToObject(cur_obj_json, "dims", dim_arr_json);
            cJSON_AddNumberToObject(cur_obj_json, "time_step", cur_metadata->time_step);

            region_arr_json = cJSON_CreateArray();
            cur_r_node      = cur_m_node->region_list_head;
            while (cur_r_node != NULL) {
                cur_region       = cur_r_node->region_list;
                region_info_json = cJSON_CreateObject();
                cJSON_AddStringToObject(region_info_json, "storage_loc", cur_region->storage_location);
                cJSON_AddNumberToObject(region_info_json, "offset", (double)cur_region->offset);
                cJSON_AddNumberToObject(region_info_json, "num_dims", cur_region->ndim);
                for (int i = 0; i < (cur_region->ndim); i++) {
                    dims[i] = (int)(cur_region->start)[i];
                }
                start_arr_json = cJSON_CreateIntArray(dims, cur_region->ndim);
                cJSON_AddItemToObject(region_info_json, "start", start_arr_json);
                for (int i = 0; i < (cur_region->ndim); i++) {
                    dims[i] = (int)(cur_region->count)[i];
                }
                count_arr_json = cJSON_CreateIntArray(dims, cur_region->ndim);
                cJSON_AddItemToObject(region_info_json, "count", count_arr_json);
                cJSON_AddNumberToObject(region_info_json, "unit_size", (double)cur_region->unit_size);
                data_type = get_data_loc_type(cur_region->data_loc_type);
                cJSON_AddStringToObject(region_info_json, "data_loc_type", data_type);
                cJSON_AddItemToArray(region_arr_json, region_info_json);
                cur_r_node = cur_r_node->next;
            }
            cJSON_AddItemToObject(cur_obj_json, "region_list_info", region_arr_json);
            if (cur_m_node->transform_list_head != NULL)
                cJSON_AddItemToObject(cur_obj_json, "transformations",
                                      transforms_json(cur_m_node->transform_list_head));

            cJSON_AddItemToArray(cont_id_json, cur_obj_json);
        }

        prev_cont_id = cur_metadata->cont_id;
        cur_m_node   = cur_m_node->next;
    }

    FILE *fp;
    if (output_file_name) {
        fp = fopen(output_file_name, "w");
        LOG_INFO("Output to [%s]\n", output_file_name);
    }
    else {
        fp = stdout;
    }
    if (list_names) {
        cJSON *all_names_json = cJSON_CreateStringArray((const char **)obj_names->items, obj_names->length);
        cJSON_AddItemToObject(output, "all_obj_names", all_names_json);
    }
    if (list_ids) {
        int id_arr[obj_ids->length > 0 ? obj_ids->length : 1];
        for (int i = 0; i < obj_ids->length; i++) {
            id_arr[i] = atoi(obj_ids->items[i]);
        }
        cJSON *all_ids_json = cJSON_CreateIntArray(id_arr, obj_ids->length);
        cJSON_AddItemToObject(output, "all_obj_ids", all_ids_json);
    }
    if (summary) {
        sprintf(buf, "pdc_ls found: %d containers, %d objects, %d regions", stats.n_cont, stats.n_obj,
                stats.n_region);
        cJSON_AddStringToObject(output, "summary", buf);
    }

    char *json_string = cJSON_Print(output);
    fprintf(fp, "%s\n", json_string);
    if (output_file_name)
        fclose(fp);

    free(json_string);
    cJSON_Delete(output);
    PDC_offline_checkpoint_free_metadata(metadata_head);
}
