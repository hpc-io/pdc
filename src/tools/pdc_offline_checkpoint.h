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

typedef struct MetadataNode {
    pdc_metadata_t *      metadata_ptr;
    struct MetadataNode * next;
    RegionNode *          region_list_head;
    pdc_obj_metadata_pkg *obj_metadata_pkg;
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
 * Dataserver regions and transfer-query packages are attached when present.
 * On failure returns FAIL and leaves *metadata_head_out unchanged.
 */
perr_t PDC_offline_checkpoint_load(FileNameNode *files, MetadataNode **metadata_head_out,
                                   pdc_offline_checkpoint_stats_t *stats_out);

void PDC_offline_checkpoint_free_metadata(MetadataNode *head);

#ifdef __cplusplus
}
#endif

#endif /* PDC_OFFLINE_CHECKPOINT_H */
