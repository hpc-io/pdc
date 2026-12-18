#ifndef PDC_OFFLINE_CHECKPOINT_H
#define PDC_OFFLINE_CHECKPOINT_H

#include <stdint.h>

#include "pdc_client_server_common.h"
#include "pdc_public.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct pdc_region_metadata_pkg {
    uint64_t *                      reg_offset;
    uint64_t *                      reg_size;
    uint32_t                        data_server_id;
    struct pdc_region_metadata_pkg *next;
} pdc_region_metadata_pkg;

typedef struct pdc_obj_metadata_pkg {
    int                          ndim;
    uint64_t                     obj_id;
    pdc_region_metadata_pkg *    regions;
    pdc_region_metadata_pkg *    regions_end;
    struct pdc_obj_metadata_pkg *next;
} pdc_obj_metadata_pkg;

typedef struct RegionNode {
    region_list_t *    region_list;
    struct RegionNode *next;
} RegionNode;

#define PDC_OFFLINE_CHECKPOINT_DIM_MAX 4 /* DIM_MAX in pdc_tf_user.h */

/* Region that passes through a transformation graph */
typedef struct TransformRegionNode {
    char *                      cur_state;
    char *                      client_state;
    char *                      store_state;
    uint64_t                    conceptual_ndim; /* region as the application sees it */
    uint64_t                    conceptual_type;
    uint64_t                    conceptual_offset[PDC_OFFLINE_CHECKPOINT_DIM_MAX];
    uint64_t                    conceptual_size[PDC_OFFLINE_CHECKPOINT_DIM_MAX];
    uint64_t                    actual_ndim; /* region as stored; 0 if never written */
    uint64_t                    actual_type;
    uint64_t                    actual_size[PDC_OFFLINE_CHECKPOINT_DIM_MAX];
    struct TransformRegionNode *next;
} TransformRegionNode;

/* Parameter block a graph function or state keeps for one region */
typedef struct TransformParamNode {
    char *                     owner_name; /* function or state name */
    int                        is_state;
    uint64_t                   flat_conceptual_offset;
    uint64_t                   size;
    struct TransformParamNode *next;
} TransformParamNode;

/* Transformation graph attached to an object on one data server */
typedef struct TransformNode {
    uint64_t              obj_id;
    char *                json_filepath;
    TransformRegionNode * regions;
    TransformParamNode *  params;
    struct TransformNode *next;
} TransformNode;

typedef struct MetadataNode {
    pdc_metadata_t *      metadata_ptr;
    struct MetadataNode * next;
    RegionNode *          region_list_head;
    pdc_obj_metadata_pkg *obj_metadata_pkg;
    TransformNode *       transform_list_head; /* one per data server holding transformed regions */
} MetadataNode;

typedef struct FileNameNode {
    char *               file_name;
    struct FileNameNode *next;
} FileNameNode;

typedef struct pdc_offline_checkpoint_stats {
    int n_cont;
    int n_obj;
    int n_region;
} pdc_offline_checkpoint_stats_t;

/**
 * Discover metadata_checkpoint.* files under path (file or directory).
 * Directory discovery walks one level of rank subdirectories, matching pdc_ls.
 * Returns a linked list of owned paths; free with PDC_offline_checkpoint_free_file_list().
 */
FileNameNode *PDC_offline_checkpoint_discover(const char *path);

void PDC_offline_checkpoint_free_file_list(FileNameNode *head);

/**
 * Load one or more BULKI checkpoint files into a MetadataNode list sorted by obj_id.
 * Dataserver regions, transfer-query packages and transformations are attached when present.
 * On failure returns FAIL and leaves *metadata_head_out unchanged.
 */
perr_t PDC_offline_checkpoint_load(FileNameNode *files, MetadataNode **metadata_head_out,
                                   pdc_offline_checkpoint_stats_t *stats_out);

void PDC_offline_checkpoint_free_metadata(MetadataNode *head);

#ifdef __cplusplus
}
#endif

#endif /* PDC_OFFLINE_CHECKPOINT_H */
