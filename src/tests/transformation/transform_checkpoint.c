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

/**
 * Test Description
 * -----------------------------------------------------------------------------
 *
 * Checks that transformation graphs survive a server checkpoint and restart.
 *
 *   transform_checkpoint write <graph>   writes two regions through <graph> (a file name in
 *                                        tf_client/graphs)
 *   transform_checkpoint read            run against the restarted server: reads the regions back
 *                                        without attaching the graph, so the data is only correct if
 *                                        the server restored the graph, the region mappings and the
 *                                        graph parameters. Then creates a new object, whose ID must
 *                                        not collide with a checkpointed one.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include "pdc.h"
#include "test_helper.h"

#define REGION_LEN  1024
#define NUM_REGIONS 2

static int
transfer(pdcid_t obj, int region, int *buf, pdc_access_t access, char *graph)
{
    int      ret_value        = TSUCCEED;
    uint64_t local_offset[1]  = {0};
    uint64_t global_offset[1] = {(uint64_t)region * REGION_LEN};
    uint64_t length[1]        = {REGION_LEN};
    pdcid_t  reg, reg_global, request, dg_id;

    TASSERT((reg = PDCregion_create(1, local_offset, length)) != 0, "Call to PDCregion_create succeeded",
            "Call to PDCregion_create failed");
    TASSERT((reg_global = PDCregion_create(1, global_offset, length)) != 0,
            "Call to PDCregion_create succeeded", "Call to PDCregion_create failed");
    if (graph != NULL) {
        TASSERT((dg_id = PDCtf_dg_json_create(graph)) != 0, "Call to PDCtf_dg_json_create succeeded",
                "Call to PDCtf_dg_json_create failed");
        TASSERT(PDCtf_attach_to_region(dg_id, obj, reg_global, "decompressed",
                                       strstr(graph, "libsod") ? "encrypted" : "compressed") >= 0,
                "Call to PDCtf_attach_to_region succeeded", "Call to PDCtf_attach_to_region failed");
    }
    TASSERT((request = PDCregion_transfer_create(buf, access, obj, reg, reg_global)) != 0,
            "Call to PDCregion_transfer_create succeeded", "Call to PDCregion_transfer_create failed");
    TASSERT(PDCregion_transfer_start(request) >= 0, "Call to PDCregion_transfer_start succeeded",
            "Call to PDCregion_transfer_start failed");
    TASSERT(PDCregion_transfer_wait(request) >= 0, "Call to PDCregion_transfer_wait succeeded",
            "Call to PDCregion_transfer_wait failed");
    TASSERT(PDCregion_transfer_close(request) >= 0, "Call to PDCregion_transfer_close succeeded",
            "Call to PDCregion_transfer_close failed");
    TASSERT(PDCregion_close(reg) >= 0, "Call to PDCregion_close succeeded", "Call to PDCregion_close failed");
    TASSERT(PDCregion_close(reg_global) >= 0, "Call to PDCregion_close succeeded",
            "Call to PDCregion_close failed");

done:
    return ret_value;
}

int
main(int argc, char **argv)
{
    pdcid_t  pdc, cont_prop, cont, obj_prop, obj, new_obj;
    uint64_t dims[1] = {REGION_LEN * NUM_REGIONS};
    int *    buf     = NULL;
    int      is_write;
    int      ret_value = TSUCCEED;
    char     graph[1024], new_name[64];

#ifdef ENABLE_MPI
    MPI_Init(&argc, &argv);
#endif

    is_write = argc == 3 && strcmp(argv[1], "write") == 0;
    if (!is_write && !(argc == 2 && strcmp(argv[1], "read") == 0))
        TGOTO_ERROR(TFAIL, "Usage: %s write <graph> | read", argv[0]);

    // On the heap: PDCregion_transfer_create keeps a pointer to it
    TASSERT((buf = (int *)malloc(sizeof(int) * REGION_LEN)) != NULL, "Buffer allocation succeeded",
            "Buffer allocation failed");

    TASSERT((pdc = PDCinit("pdc")) != 0, "Call to PDCinit succeeded", "Call to PDCinit failed");
    TASSERT((obj_prop = PDCprop_create(PDC_OBJ_CREATE, pdc)) != 0, "Call to PDCprop_create succeeded",
            "Call to PDCprop_create failed");
    TASSERT(PDCprop_set_obj_type(obj_prop, PDC_INT) >= 0, "Call to PDCprop_set_obj_type succeeded",
            "Call to PDCprop_set_obj_type failed");
    TASSERT(PDCprop_set_obj_dims(obj_prop, 1, dims) >= 0, "Call to PDCprop_set_obj_dims succeeded",
            "Call to PDCprop_set_obj_dims failed");
    TASSERT(PDCprop_set_obj_user_id(obj_prop, getuid()) >= 0, "Call to PDCprop_set_obj_user_id succeeded",
            "Call to PDCprop_set_obj_user_id failed");
    TASSERT(PDCprop_set_obj_app_name(obj_prop, "TransformCheckpoint") >= 0,
            "Call to PDCprop_set_obj_app_name succeeded", "Call to PDCprop_set_obj_app_name failed");
    TASSERT(PDCprop_set_obj_transfer_region_type(obj_prop, PDC_REGION_STATIC) >= 0,
            "Call to PDCprop_set_obj_transfer_region_type succeeded",
            "Call to PDCprop_set_obj_transfer_region_type failed");

    if (is_write) {
        snprintf(graph, sizeof(graph), "%s%s", TF_GRAPHS_DIR, argv[2]);
        TASSERT((cont_prop = PDCprop_create(PDC_CONT_CREATE, pdc)) != 0, "Call to PDCprop_create succeeded",
                "Call to PDCprop_create failed");
        TASSERT((cont = PDCcont_create("transform_cont", cont_prop)) != 0, "Call to PDCcont_create succeeded",
                "Call to PDCcont_create failed");
        TASSERT((obj = PDCobj_create(cont, "transform_obj", obj_prop)) != 0,
                "Call to PDCobj_create succeeded", "Call to PDCobj_create failed");
        TASSERT(PDCprop_close(cont_prop) >= 0, "Call to PDCprop_close succeeded",
                "Call to PDCprop_close failed");
    }
    else {
        TASSERT((cont = PDCcont_open("transform_cont", pdc)) != 0, "Call to PDCcont_open succeeded",
                "Call to PDCcont_open failed");
        TASSERT((obj = PDCobj_open("transform_obj", pdc)) != 0, "Call to PDCobj_open succeeded",
                "Call to PDCobj_open failed");
    }

    for (int r = 0; r < NUM_REGIONS; r++) {
        for (int i = 0; i < REGION_LEN; i++)
            buf[i] = is_write ? r * REGION_LEN + i : -1;
        if (transfer(obj, r, buf, is_write ? PDC_WRITE : PDC_READ, is_write ? graph : NULL) != TSUCCEED)
            TGOTO_ERROR(TFAIL, "Transfer of region %d failed", r);
        for (int i = 0; i < REGION_LEN; i++) {
            if (buf[i] != r * REGION_LEN + i)
                TGOTO_ERROR(TFAIL, "Wrong value in region %d at %d: %d", r, i, buf[i]);
        }
    }

    if (!is_write) {
        // "read" may run more than once, after further restarts
        snprintf(new_name, sizeof(new_name), "after_restart_obj_%d", (int)getpid());
        TASSERT((new_obj = PDCobj_create(cont, new_name, obj_prop)) != 0, "Call to PDCobj_create succeeded",
                "Call to PDCobj_create failed");
        if (PDCobj_get_info(new_obj)->meta_id == PDCobj_get_info(obj)->meta_id)
            TGOTO_ERROR(TFAIL, "New object reuses the ID of a checkpointed object");
        TASSERT(PDCobj_close(new_obj) >= 0, "Call to PDCobj_close succeeded", "Call to PDCobj_close failed");
    }

    TASSERT(PDCobj_close(obj) >= 0, "Call to PDCobj_close succeeded", "Call to PDCobj_close failed");
    TASSERT(PDCcont_close(cont) >= 0, "Call to PDCcont_close succeeded", "Call to PDCcont_close failed");
    TASSERT(PDCprop_close(obj_prop) >= 0, "Call to PDCprop_close succeeded", "Call to PDCprop_close failed");
    TASSERT(PDCclose(pdc) >= 0, "Call to PDCclose succeeded", "Call to PDCclose failed");

done:
    free(buf);
#ifdef ENABLE_MPI
    MPI_Finalize();
#endif
    return ret_value;
}
