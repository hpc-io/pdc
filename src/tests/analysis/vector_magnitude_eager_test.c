/**
 * Test Description
 * -----------------------------------------------------------------------------
 *
 * Usage: vector_magnitude_eager_test <num_regions> [compress]
 *
 * Attaches every state of the "vector_magnitude" graph to num_regions regions
 * of the same objects before any I/O, then writes the inputs. Each region must
 * keep its own bindings (4 per region), and the last input write must compute
 * and store the region's output. With "compress", the inputs also have a PDC TF
 * zfp graph attached.
 *
 * Reading a bound output computes it if needed, which would hide a missing
 * eager computation. So the output is first read through two half regions:
 * these are not bound to the graph, and only return what is already stored.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <math.h>
#include <unistd.h>

#include "pdc.h"
#include "test_helper.h"

#define REGION_LEN  128
#define MAX_REGIONS 64
#define NUM_INPUTS  3

static int
transfer(void *buf, pdc_access_t access, pdcid_t obj, uint64_t offset, uint64_t size)
{
    pdcid_t  reg, reg_global, request;
    uint64_t local_offset = 0;
    int      ret_value    = TSUCCEED;

    TASSERT((reg = PDCregion_create(1, &local_offset, &size)) != 0, "Call to PDCregion_create succeeded",
            "Call to PDCregion_create failed");
    TASSERT((reg_global = PDCregion_create(1, &offset, &size)) != 0, "Call to PDCregion_create succeeded",
            "Call to PDCregion_create failed");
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

static float
input_value(int input, uint64_t i)
{
    return (float)(i + (uint64_t)input);
}

static int
check_magnitude(const double *mag, uint64_t offset, double epsilon, const char *what)
{
    for (uint64_t i = 0; i < REGION_LEN; i++) {
        double sum = 0;
        for (int k = 0; k < NUM_INPUTS; k++)
            sum += (double)input_value(k, offset + i) * input_value(k, offset + i);
        if (!(fabs(mag[i] - sqrt(sum)) <= epsilon)) {
            LOG_ERROR("%s: magnitude[%d] = %f, expected %f\n", what, (int)(offset + i), mag[i], sqrt(sum));
            return TFAIL;
        }
    }
    return TSUCCEED;
}

int
main(int argc, char **argv)
{
    const char *input_names[NUM_INPUTS] = {"vx", "vy", "vz"};
    pdcid_t     pdc, cont_prop, cont, prop_in, prop_out, mag_obj, dg, tf_dg = 0;
    pdcid_t     in_objs[NUM_INPUTS], regions[MAX_REGIONS];
    uint64_t    dims[1], offset, size = REGION_LEN;
    float *     in_data     = NULL;
    double *    mag_data    = NULL;
    int         num_regions = argc > 1 ? atoi(argv[1]) : 1;
    bool        compress    = argc > 2 && strcmp(argv[2], "compress") == 0;
    double      epsilon     = compress ? 1e-2 : 1e-6; // zfp is lossy
    int         ret_value   = TSUCCEED;

#ifdef ENABLE_MPI
    MPI_Init(&argc, &argv);
#endif

    if (num_regions < 1 || num_regions > MAX_REGIONS)
        TGOTO_ERROR(TFAIL, "num_regions must be between 1 and %d", MAX_REGIONS);
    dims[0] = (uint64_t)num_regions * REGION_LEN;

    in_data  = (float *)malloc(sizeof(float) * REGION_LEN);
    mag_data = (double *)malloc(sizeof(double) * REGION_LEN);
    TASSERT(in_data != NULL && mag_data != NULL, "Buffer allocation succeeded", "Buffer allocation failed");

    TASSERT((pdc = PDCinit("pdc")) != 0, "Call to PDCinit succeeded", "Call to PDCinit failed");
    TASSERT((cont_prop = PDCprop_create(PDC_CONT_CREATE, pdc)) != 0, "Call to PDCprop_create succeeded",
            "Call to PDCprop_create failed");
    TASSERT((cont = PDCcont_create("eager_cont", cont_prop)) != 0, "Call to PDCcont_create succeeded",
            "Call to PDCcont_create failed");
    TASSERT((prop_in = PDCprop_create(PDC_OBJ_CREATE, pdc)) != 0, "Call to PDCprop_create succeeded",
            "Call to PDCprop_create failed");
    TASSERT((prop_out = PDCprop_create(PDC_OBJ_CREATE, pdc)) != 0, "Call to PDCprop_create succeeded",
            "Call to PDCprop_create failed");
    TASSERT(PDCprop_set_obj_type(prop_in, PDC_FLOAT) >= 0 && PDCprop_set_obj_type(prop_out, PDC_DOUBLE) >= 0,
            "Call to PDCprop_set_obj_type succeeded", "Call to PDCprop_set_obj_type failed");
    TASSERT(PDCprop_set_obj_dims(prop_in, 1, dims) >= 0 && PDCprop_set_obj_dims(prop_out, 1, dims) >= 0,
            "Call to PDCprop_set_obj_dims succeeded", "Call to PDCprop_set_obj_dims failed");
    TASSERT(PDCprop_set_obj_transfer_region_type(prop_in, PDC_REGION_STATIC) >= 0 &&
                PDCprop_set_obj_transfer_region_type(prop_out, PDC_REGION_STATIC) >= 0,
            "Call to PDCprop_set_obj_transfer_region_type succeeded",
            "Call to PDCprop_set_obj_transfer_region_type failed");

    for (int k = 0; k < NUM_INPUTS; k++)
        TASSERT((in_objs[k] = PDCobj_create(cont, input_names[k], prop_in)) != 0,
                "Call to PDCobj_create succeeded", "Call to PDCobj_create failed");
    TASSERT((mag_obj = PDCobj_create(cont, "magnitude", prop_out)) != 0, "Call to PDCobj_create succeeded",
            "Call to PDCobj_create failed");

    TASSERT((dg = PDCan_dg_json_create(AN_GRAPHS_DIR "vector_magnitude.json")) != 0,
            "Call to PDCan_dg_json_create succeeded", "Call to PDCan_dg_json_create failed");
    if (compress)
        TASSERT((tf_dg = PDCtf_dg_json_create(TF_GRAPHS_DIR "zfp.json")) != 0,
                "Call to PDCtf_dg_json_create succeeded", "Call to PDCtf_dg_json_create failed");

    // Attach everything before any I/O
    for (int r = 0; r < num_regions; r++) {
        offset = (uint64_t)r * REGION_LEN;
        TASSERT((regions[r] = PDCregion_create(1, &offset, &size)) != 0, "Call to PDCregion_create succeeded",
                "Call to PDCregion_create failed");
        for (int k = 0; k < NUM_INPUTS; k++) {
            if (compress)
                TASSERT(PDCtf_attach_to_region(tf_dg, in_objs[k], regions[r], "decompressed", "compressed") ==
                            SUCCEED,
                        "Call to PDCtf_attach_to_region succeeded", "Call to PDCtf_attach_to_region failed");
            TASSERT(PDCan_attach_to_region(dg, (char *)input_names[k], in_objs[k], regions[r]) == SUCCEED,
                    "Call to PDCan_attach_to_region succeeded", "Call to PDCan_attach_to_region failed");
        }
        TASSERT(PDCan_attach_to_region(dg, "magnitude", mag_obj, regions[r]) == SUCCEED,
                "Call to PDCan_attach_to_region succeeded", "Call to PDCan_attach_to_region failed");
    }

    for (int r = 0; r < num_regions; r++) {
        offset = (uint64_t)r * REGION_LEN;
        for (int k = 0; k < NUM_INPUTS; k++) {
            for (uint64_t i = 0; i < REGION_LEN; i++)
                in_data[i] = input_value(k, offset + i);
            if (transfer(in_data, PDC_WRITE, in_objs[k], offset, REGION_LEN) != TSUCCEED)
                TGOTO_ERROR(TFAIL, "Failed to write %s in region %d", input_names[k], r);
        }
    }

    for (int r = 0; r < num_regions; r++) {
        offset = (uint64_t)r * REGION_LEN;

        // Not bound to the graph: only finds an output that was computed by the writes
        memset(mag_data, 0, sizeof(double) * REGION_LEN);
        if (transfer(mag_data, PDC_READ, mag_obj, offset, REGION_LEN / 2) != TSUCCEED ||
            transfer(mag_data + REGION_LEN / 2, PDC_READ, mag_obj, offset + REGION_LEN / 2, REGION_LEN / 2) !=
                TSUCCEED)
            TGOTO_ERROR(TFAIL, "Failed to read the stored output of region %d", r);
        if (check_magnitude(mag_data, offset, epsilon, "Stored by the last input write") != TSUCCEED)
            TGOTO_ERROR(TFAIL, "Region %d was not computed eagerly", r);

        memset(mag_data, 0, sizeof(double) * REGION_LEN);
        if (transfer(mag_data, PDC_READ, mag_obj, offset, REGION_LEN) != TSUCCEED)
            TGOTO_ERROR(TFAIL, "Failed to read the output of region %d", r);
        if (check_magnitude(mag_data, offset, epsilon, "Bound region read") != TSUCCEED)
            TGOTO_ERROR(TFAIL, "Wrong output in region %d", r);
    }

    for (int r = 0; r < num_regions; r++)
        TASSERT(PDCregion_close(regions[r]) >= 0, "Call to PDCregion_close succeeded",
                "Call to PDCregion_close failed");
    if (compress)
        TASSERT(PDCtf_close_dg(tf_dg) >= 0, "Call to PDCtf_close_dg succeeded",
                "Call to PDCtf_close_dg failed");
    TASSERT(PDCan_close_dg(dg) >= 0, "Call to PDCan_close_dg succeeded", "Call to PDCan_close_dg failed");
    for (int k = 0; k < NUM_INPUTS; k++)
        TASSERT(PDCobj_close(in_objs[k]) >= 0, "Call to PDCobj_close succeeded",
                "Call to PDCobj_close failed");
    TASSERT(PDCobj_close(mag_obj) >= 0, "Call to PDCobj_close succeeded", "Call to PDCobj_close failed");
    TASSERT(PDCcont_close(cont) >= 0, "Call to PDCcont_close succeeded", "Call to PDCcont_close failed");
    TASSERT(PDCprop_close(prop_in) >= 0 && PDCprop_close(prop_out) >= 0 && PDCprop_close(cont_prop) >= 0,
            "Call to PDCprop_close succeeded", "Call to PDCprop_close failed");
    TASSERT(PDCclose(pdc) >= 0, "Call to PDCclose succeeded", "Call to PDCclose failed");

done:
    free(in_data);
    free(mag_data);
#ifdef ENABLE_MPI
    MPI_Finalize();
#endif
    return ret_value;
}
