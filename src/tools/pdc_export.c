#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <time.h>
#include <sys/stat.h>
#include <sys/types.h>
#include "hdf5.h"
#include "pdc_generic.h"

/* #define ENABLE_MPI 1 */

#ifdef ENABLE_MPI
#include "mpi.h"
#endif

#include "pdc.h"
#include "pdc_client_server_common.h"
#include "pdc_client_connect.h"
#include "pdc_offline_checkpoint.h"
#include "pdc_server_metadata.h"

const char *avail_args[] = {"-f"};
const int   num_args     = 1;

int     rank = 0, size = 1;
pdcid_t pdc_id_g = 0;

int    pdc_server_rank_g = 0;
int    pdc_server_size_g = 1;
double total_mem_usage_g = 0.0;

hid_t
get_h5type(pdc_var_type_t pdc_type)
{
    if (pdc_type == PDC_INT) {
        return H5T_NATIVE_INT;
    }
    else if (pdc_type == PDC_FLOAT) {
        return H5T_NATIVE_FLOAT;
    }
    else if (pdc_type == PDC_CHAR) {
        return H5T_NATIVE_CHAR;
    }
    else {
        return H5T_NATIVE_INT;
    }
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

static void pdc_export_checkpoint(FileNameNode *file_name_node, int argc, char *argv[]);

int
main(int argc, char *argv[])
{
    FileNameNode *head;

#ifdef ENABLE_MPI
    MPI_Init(&argc, &argv);
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);
#endif

    pdc_id_g = PDCinit("pdc");

    if (argc == 1) {
        LOG_ERROR("Expected directory/checkpoint file.\n");
        return 1;
    }

    head = PDC_offline_checkpoint_discover(argv[1]);
    if (head == NULL) {
        LOG_ERROR("Unable to open/locate checkpoint file(s).\n");
        return 1;
    }

    pdc_export_checkpoint(head, argc, argv);
    PDC_offline_checkpoint_free_file_list(head);

#ifdef ENABLE_MPI
    MPI_Finalize();
#endif
    return 0;
}

static void
pdc_export_checkpoint(FileNameNode *file_name_node, int argc, char *argv[])
{
    int                            arg_index     = 2;
    MetadataNode *                 metadata_head = NULL;
    pdc_offline_checkpoint_stats_t stats;
    FileNameNode *                 cur_file_node = file_name_node;
    struct stat                    attr;
    int                            prev_cont_id = -1;
    MetadataNode *                 cur_metadata_node;
    pdc_metadata_t *               cur_metadata;
    hid_t                          file_id  = -1;
    hid_t                          group_id = -1;
    hid_t                          dset_id;

    while (arg_index < argc) {
        if (is_arg(argv[arg_index]) == 0) {
            LOG_ERROR("Improperly formatted argument(s).\n");
            return;
        }
        if (strcmp(argv[arg_index], "-f") == 0) {
            arg_index++;
            if (arg_index >= argc || strcmp(argv[arg_index], "hdf5") != 0) {
                LOG_ERROR("The specified file format is not supported.\n");
                return;
            }
        }
        arg_index++;
    }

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

    LOG_INFO("Loaded %d containers, %d objects, %d regions from checkpoint\n", stats.n_cont, stats.n_obj,
             stats.n_region);

    cur_metadata_node = metadata_head;
    while (cur_metadata_node != NULL) {
        cur_metadata = cur_metadata_node->metadata_ptr;

        /* if new container id, then create new group */
        if (prev_cont_id != cur_metadata->cont_id) {
            if (prev_cont_id != -1) {
                H5Gclose(group_id);
                H5Fclose(file_id);
            }
            char buf[32];
            sprintf(buf, "%d.hdf5", cur_metadata->cont_id);
            file_id = H5Fcreate(buf, H5F_ACC_TRUNC, H5P_DEFAULT, H5P_DEFAULT);
            sprintf(buf, "%d", cur_metadata->cont_id);
            group_id = H5Gcreate(file_id, buf, H5P_DEFAULT, H5P_DEFAULT, H5P_DEFAULT);
        }

        /* create a dataset for each object */
        char buf[32];
        sprintf(buf, "%llu", (unsigned long long)cur_metadata->obj_id);
        hid_t sid       = H5Screate_simple(cur_metadata->ndim, (hsize_t *)(cur_metadata->dims), NULL);
        hid_t data_type = get_h5type(cur_metadata->data_type);
        dset_id = H5Dcreate(group_id, cur_metadata->obj_name, data_type, sid, H5P_DEFAULT, H5P_DEFAULT,
                            H5P_DEFAULT);
        if (dset_id < 0) {
            char *full_path = (char *)malloc(strlen(cur_metadata->obj_name) + 1);
            strcpy(full_path, cur_metadata->obj_name);

            char * last_slash = strrchr(full_path, '/');
            size_t length     = last_slash - full_path + 1;
            char   temp[length + 1];
            memcpy(temp, full_path, length);
            temp[length] = '\0';

            sprintf(buf, "%d", cur_metadata->cont_id);
            char *cur_path = (char *)malloc(strlen(cur_metadata->obj_name) + strlen(buf) + 1);
            strcpy(cur_path, buf);
            const char delim[2] = "/";
            char *     token;
            token              = strtok(temp, delim);
            hid_t cur_group_id = group_id;
            while (token != NULL) {
                LOG_INFO("%s\n", token);
                strcat(cur_path, "/");
                strcat(cur_path, token);
                cur_group_id = H5Gopen(file_id, cur_path, H5P_DEFAULT);
                if (cur_group_id < 0) {
                    cur_group_id = H5Gcreate(file_id, cur_path, H5P_DEFAULT, H5P_DEFAULT, H5P_DEFAULT);
                }
                token = strtok(NULL, delim);
            }
            free(full_path);
            full_path = (char *)malloc(strlen(cur_metadata->obj_name) + strlen(buf) + 1);
            strcpy(full_path, buf);
            strcat(full_path, cur_metadata->obj_name);
            dset_id = H5Dcreate(file_id, full_path, data_type, sid, H5P_DEFAULT, H5P_DEFAULT, H5P_DEFAULT);
            free(full_path);
            free(cur_path);
            if (dset_id < 0) {
                LOG_ERROR("create dset failed\n");
            }
        }
        int buf_size = 1;
        for (int i = 0; i < cur_metadata->ndim; i++) {
            buf_size *= (int)(cur_metadata->dims)[i];
        }
        hsize_t dtype_size = H5Tget_size(data_type);
        void *  data_buf   = malloc(buf_size * dtype_size);

        uint64_t region_offset[10], region_size[10];
        for (int i = 0; i < cur_metadata->ndim; i++) {
            region_offset[i] = 0;
            region_size[i]   = (cur_metadata->dims)[i];
        }

        pdcid_t local_region  = PDCregion_create(cur_metadata->ndim, region_offset, region_size);
        pdcid_t remote_region = PDCregion_create(cur_metadata->ndim, region_offset, region_size);
        pdcid_t local_obj_id  = PDCobj_open(cur_metadata->obj_name, pdc_id_g);
        pdcid_t transfer_request =
            PDCregion_transfer_create(data_buf, PDC_READ, local_obj_id, local_region, remote_region);
        PDCregion_transfer_start(transfer_request);
        PDCregion_transfer_wait(transfer_request);

        H5Dwrite(dset_id, data_type, H5S_ALL, H5S_ALL, H5P_DEFAULT, data_buf);
        H5Dclose(dset_id);
        free(data_buf);

        prev_cont_id      = cur_metadata->cont_id;
        cur_metadata_node = cur_metadata_node->next;
    }

    if (prev_cont_id != -1) {
        H5Gclose(group_id);
        H5Fclose(file_id);
    }

    PDC_offline_checkpoint_free_metadata(metadata_head);
}
