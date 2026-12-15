/*
 * Verify HDF5 output from pdc_export after a checkpoint/restart round-trip.
 */

#include <dirent.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "hdf5.h"

#define BUF_LEN  32
#define OBJ_NAME "export_ckpt_obj"

static int
ends_with(const char *s, const char *suffix)
{
    size_t slen = strlen(s);
    size_t xlen = strlen(suffix);
    if (slen < xlen)
        return 0;
    return strcmp(s + slen - xlen, suffix) == 0;
}

static int
is_cont_hdf5(const char *name)
{
    /* Match <digits>.hdf5 produced by pdc_export. */
    size_t i;
    size_t len;

    if (!ends_with(name, ".hdf5"))
        return 0;
    len = strlen(name) - 5;
    if (len == 0)
        return 0;
    for (i = 0; i < len; i++) {
        if (name[i] < '0' || name[i] > '9')
            return 0;
    }
    return 1;
}

static int
verify_file(const char *fname)
{
    hid_t   file_id, dset_id;
    char    cont_id_str[64];
    char    dset_path[128];
    size_t  len;
    int     data[BUF_LEN];
    int     i;
    herr_t  status;

    len = strlen(fname) - 5;
    if (len >= sizeof(cont_id_str))
        return 1;
    memcpy(cont_id_str, fname, len);
    cont_id_str[len] = '\0';
    snprintf(dset_path, sizeof(dset_path), "/%s/%s", cont_id_str, OBJ_NAME);

    file_id = H5Fopen(fname, H5F_ACC_RDONLY, H5P_DEFAULT);
    if (file_id < 0) {
        fprintf(stderr, "Failed to open HDF5 file %s\n", fname);
        return 1;
    }

    dset_id = H5Dopen2(file_id, dset_path, H5P_DEFAULT);
    if (dset_id < 0) {
        /* Fallback: dataset may be at root of the cont group via relative open. */
        hid_t group_id = H5Gopen2(file_id, cont_id_str, H5P_DEFAULT);
        if (group_id < 0) {
            fprintf(stderr, "Failed to open group/dataset path %s in %s\n", dset_path, fname);
            H5Fclose(file_id);
            return 1;
        }
        dset_id = H5Dopen2(group_id, OBJ_NAME, H5P_DEFAULT);
        H5Gclose(group_id);
        if (dset_id < 0) {
            fprintf(stderr, "Failed to open dataset %s in %s\n", OBJ_NAME, fname);
            H5Fclose(file_id);
            return 1;
        }
    }

    memset(data, 0, sizeof(data));
    status = H5Dread(dset_id, H5T_NATIVE_INT, H5S_ALL, H5S_ALL, H5P_DEFAULT, data);
    H5Dclose(dset_id);
    H5Fclose(file_id);
    if (status < 0) {
        fprintf(stderr, "Failed to read dataset from %s\n", fname);
        return 1;
    }

    for (i = 0; i < BUF_LEN; i++) {
        if (data[i] != i) {
            fprintf(stderr, "Value mismatch at %d: got %d expected %d\n", i, data[i], i);
            return 1;
        }
    }

    printf("Verified %s dataset %s (%d ints)\n", fname, OBJ_NAME, BUF_LEN);
    return 0;
}

int
main(int argc, char **argv)
{
    DIR *          d;
    struct dirent *ent;
    int            found = 0;
    int            ret   = 1;

    (void)argc;
    (void)argv;

    d = opendir(".");
    if (d == NULL) {
        fprintf(stderr, "Failed to open current directory\n");
        return 1;
    }

    while ((ent = readdir(d)) != NULL) {
        if (!is_cont_hdf5(ent->d_name))
            continue;
        found = 1;
        ret   = verify_file(ent->d_name);
        if (ret != 0)
            break;
    }
    closedir(d);

    if (!found) {
        fprintf(stderr, "No <cont_id>.hdf5 file found from pdc_export\n");
        return 1;
    }
    return ret;
}
