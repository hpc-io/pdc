/*
 * Seed a small typed object for pdc_export checkpoint round-trip testing.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "pdc.h"
#include "test_helper.h"

#define BUF_LEN  32
#define OBJ_NAME "export_ckpt_obj"

int
main(int argc, char **argv)
{
    pdcid_t  pdc, cont_prop, cont, obj_prop, obj, reg, reg_global, transfer_request;
    char     cont_name[128];
    uint64_t dims[1];
    uint64_t offset[1], offset_length[1];
    int *    data;
    int      i;
    int      ret_value = TSUCCEED;
    int      rank = 0, size = 1;

    (void)argc;
    (void)argv;

#ifdef ENABLE_MPI
    MPI_Init(&argc, &argv);
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);
#endif

    data = (int *)malloc(sizeof(int) * BUF_LEN);
    for (i = 0; i < BUF_LEN; i++)
        data[i] = i;

    TASSERT((pdc = PDCinit("pdc")) != 0, "PDCinit succeeded", "PDCinit failed");
    TASSERT((cont_prop = PDCprop_create(PDC_CONT_CREATE, pdc)) != 0, "cont prop create succeeded",
            "cont prop create failed");

    sprintf(cont_name, "export_ckpt_cont_%d", rank);
    TASSERT((cont = PDCcont_create(cont_name, cont_prop)) != 0, "cont create succeeded",
            "cont create failed");

    TASSERT((obj_prop = PDCprop_create(PDC_OBJ_CREATE, pdc)) != 0, "obj prop create succeeded",
            "obj prop create failed");
    TASSERT(PDCprop_set_obj_type(obj_prop, PDC_INT) >= 0, "set type succeeded", "set type failed");
    dims[0] = BUF_LEN;
    TASSERT(PDCprop_set_obj_dims(obj_prop, 1, dims) >= 0, "set dims succeeded", "set dims failed");

    TASSERT((obj = PDCobj_create(cont, OBJ_NAME, obj_prop)) != 0, "obj create succeeded",
            "obj create failed");

    offset[0]        = 0;
    offset_length[0] = BUF_LEN;
    TASSERT((reg = PDCregion_create(1, offset, offset_length)) != 0, "local region create succeeded",
            "local region create failed");
    TASSERT((reg_global = PDCregion_create(1, offset, offset_length)) != 0, "global region create succeeded",
            "global region create failed");

    TASSERT((transfer_request = PDCregion_transfer_create(data, PDC_WRITE, obj, reg, reg_global)) != 0,
            "transfer create succeeded", "transfer create failed");
    TASSERT(PDCregion_transfer_start(transfer_request) >= 0, "transfer start succeeded",
            "transfer start failed");
    TASSERT(PDCregion_transfer_wait(transfer_request) >= 0, "transfer wait succeeded",
            "transfer wait failed");
    TASSERT(PDCregion_transfer_close(transfer_request) >= 0, "transfer close succeeded",
            "transfer close failed");

    TASSERT(PDCregion_close(reg) >= 0, "local region close succeeded", "local region close failed");
    TASSERT(PDCregion_close(reg_global) >= 0, "global region close succeeded", "global region close failed");
    TASSERT(PDCobj_close(obj) >= 0, "obj close succeeded", "obj close failed");
    TASSERT(PDCcont_close(cont) >= 0, "cont close succeeded", "cont close failed");
    TASSERT(PDCprop_close(obj_prop) >= 0, "obj prop close succeeded", "obj prop close failed");
    TASSERT(PDCprop_close(cont_prop) >= 0, "cont prop close succeeded", "cont prop close failed");
    TASSERT(PDCclose(pdc) >= 0, "PDCclose succeeded", "PDCclose failed");

done:
    free(data);
#ifdef ENABLE_MPI
    MPI_Finalize();
#endif
    return ret_value;
}
