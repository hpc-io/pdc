#ifndef PDC_SERVER_REGION_REQUEST_HANDLER_H
#define PDC_SERVER_REGION_REQUEST_HANDLER_H

#include "pdc_timing.h"
#include "pdc_tf_server.h"
#include "pdc_an_server.h"

hg_return_t
transfer_request_all_bulk_transfer_read_cb2(const struct hg_cb_info *info)
{
    FUNC_ENTER(NULL);

    hg_return_t                                   ret              = HG_SUCCESS;
    struct transfer_request_all_local_bulk_args2 *local_bulk_args2 = info->arg;
    int                                           i;

#ifdef PDC_TIMING
    double end, start;
#endif

    pthread_mutex_lock(&transfer_request_status_mutex);
    for (i = 0; i < local_bulk_args2->request_data.n_objs; ++i) {
        PDC_finish_request(local_bulk_args2->transfer_request_id[i]);
    }
    pthread_mutex_unlock(&transfer_request_status_mutex);
    clean_write_bulk_data(&(local_bulk_args2->request_data));
    local_bulk_args2->data_buf            = (void *)PDC_free(local_bulk_args2->data_buf);
    local_bulk_args2->transfer_request_id = (uint64_t *)PDC_free(local_bulk_args2->transfer_request_id);
    HG_Bulk_free(local_bulk_args2->bulk_handle);
    HG_Destroy(local_bulk_args2->handle);
    local_bulk_args2 = (struct transfer_request_all_local_bulk_args2 *)PDC_free(local_bulk_args2);

#ifdef PDC_TIMING
    // transfer_request_inner_read_all_bulk is purely for transferring read data from server to client.
    end   = MPI_Wtime();
    start = local_bulk_args2->start_time;
    pdc_server_timings->PDCreg_transfer_request_inner_read_all_bulk_rpc += end - start;
    pdc_timestamp_register(pdc_transfer_request_inner_read_all_bulk_timestamps, start, end);
#endif

    FUNC_LEAVE(ret);
}

hg_return_t
transfer_request_all_bulk_transfer_read_cb(const struct hg_cb_info *info)
{
    FUNC_ENTER(NULL);

    struct transfer_request_all_local_bulk_args2 *local_bulk_args2;
    struct transfer_request_all_local_bulk_args * local_bulk_args = info->arg;
    const struct hg_info *                        handle_info;
    transfer_request_all_data                     request_data;
    hg_return_t                                   ret = HG_SUCCESS;
    struct pdc_region_info *                      remote_reg_info;
    int                                           i, j;
    uint64_t                                      total_mem_size, mem_size;
    char *                                        ptr;

#ifdef PDC_TIMING
    double end;
#endif

    handle_info         = HG_Get_info(local_bulk_args->handle);
    request_data.n_objs = local_bulk_args->in.n_objs;
    parse_bulk_data(local_bulk_args->data_buf, &request_data, PDC_READ);

    remote_reg_info = (struct pdc_region_info *)PDC_malloc(sizeof(struct pdc_region_info));
    total_mem_size  = 0;
    for (i = 0; i < request_data.n_objs; ++i) {
        mem_size = request_data.unit[i];
        for (j = 0; j < request_data.remote_ndim[i]; ++j) {
            mem_size *= request_data.remote_length[i][j];
        }
        total_mem_size += mem_size;
    }

    local_bulk_args2 = (struct transfer_request_all_local_bulk_args2 *)PDC_malloc(
        sizeof(struct transfer_request_all_local_bulk_args2));
    local_bulk_args2->data_buf = (char *)PDC_malloc(total_mem_size);
    ptr                        = local_bulk_args2->data_buf;

#ifndef PDC_SERVER_CACHE
    data_server_region_t **temp_ptrs =
        (data_server_region_t **)PDC_malloc(sizeof(data_server_region_t *) * request_data.n_objs);
    for (i = 0; i < request_data.n_objs; ++i) {
        temp_ptrs[i] = PDC_Server_get_obj_region(request_data.obj_id[i]);
        PDC_Server_register_obj_region_by_pointer(temp_ptrs + i, request_data.obj_id[i], 1);
    }
#endif
    for (i = 0; i < request_data.n_objs; ++i) {
        remote_reg_info->ndim   = request_data.remote_ndim[i];
        remote_reg_info->offset = request_data.remote_offset[i];
        remote_reg_info->size   = request_data.remote_length[i];

        mem_size = request_data.unit[i];
        LOG_DEBUG("Unit %d\n", request_data.unit[i]);
        for (j = 0; j < request_data.remote_ndim[i]; ++j) {
            mem_size *= request_data.remote_length[i][j];
            LOG_DEBUG("Remote length %d\n", remote_reg_info->offset[i]);
        }

#ifdef PDC_SERVER_CACHE
        PDC_transfer_request_data_read_from(request_data.obj_id[i], request_data.obj_ndim[i],
                                            request_data.obj_dims[i], remote_reg_info, (void *)ptr,
                                            request_data.unit[i]);
#else
        PDC_Server_transfer_request_io(request_data.obj_id[i], request_data.obj_ndim[i],
                                       request_data.obj_dims[i], remote_reg_info, (void *)ptr,
                                       request_data.unit[i], 0);
#endif
        ptr += mem_size;
    }
#ifndef PDC_SERVER_CACHE
    for (i = 0; i < request_data.n_objs; ++i)
        PDC_Server_unregister_obj_region_by_pointer(temp_ptrs[i], 1);
    temp_ptrs = (data_server_region_t **)PDC_free(temp_ptrs);
#endif

#ifdef PDC_TIMING
    // PDCreg_transfer_request_wait_all_read_bulk includes the timing for transfering metadata and read I/O
    // time.
    end = MPI_Wtime();
    pdc_server_timings->PDCreg_transfer_request_start_all_read_bulk_rpc += end - local_bulk_args->start_time;
    pdc_timestamp_register(pdc_transfer_request_start_all_read_bulk_timestamps, local_bulk_args->start_time,
                           end);

    local_bulk_args2->start_time = end;
#endif
    local_bulk_args2->handle              = local_bulk_args->handle;
    local_bulk_args2->transfer_request_id = local_bulk_args->transfer_request_id;
    local_bulk_args2->request_data        = request_data;

    ret = HG_Bulk_create(handle_info->hg_class, 1, &(local_bulk_args2->data_buf), &total_mem_size,
                         HG_BULK_READWRITE, &(local_bulk_args2->bulk_handle));
    if (ret != HG_SUCCESS) {
        LOG_ERROR("Error with HG_Bulk_create\n");
    }

    // This is the actual data transfer. When transfer is finished, we are heading our way to the function
    // transfer_request_bulk_transfer_cb.
    ret =
        HG_Bulk_transfer(handle_info->context, transfer_request_all_bulk_transfer_read_cb2, local_bulk_args2,
                         HG_BULK_PUSH, handle_info->addr, local_bulk_args->in.local_bulk_handle, 0,
                         local_bulk_args2->bulk_handle, 0, total_mem_size, HG_OP_ID_IGNORE);
    if (ret != HG_SUCCESS)
        LOG_ERROR("Error with HG_Bulk_transfer: %d\n", ret);
    // pointers in request_data are freed in the next call back function
    local_bulk_args->data_buf = (void *)PDC_free(local_bulk_args->data_buf);
    remote_reg_info           = (struct pdc_region_info *)PDC_free(remote_reg_info);

    HG_Bulk_free(local_bulk_args->bulk_handle);

    HG_Free_input(local_bulk_args->handle, &(local_bulk_args->in));

    local_bulk_args = (struct transfer_request_all_local_bulk_args *)PDC_free(local_bulk_args);

    FUNC_LEAVE(ret);
}

hg_return_t
transfer_request_all_bulk_transfer_write_cb(const struct hg_cb_info *info)
{
    FUNC_ENTER(NULL);

    struct transfer_request_all_local_bulk_args *local_bulk_args = info->arg;
    transfer_request_all_data                    request_data;
    hg_return_t                                  ret = HG_SUCCESS;
    struct pdc_region_info *                     remote_reg_info;
    int                                          i;
    char                                         cur_time[64];

    gettimeofday(&last_cache_activity_timeval_g, NULL);

#ifdef PDC_TIMING
    double end = MPI_Wtime(), start;
    pdc_server_timings->PDCreg_transfer_request_start_all_write_bulk_rpc += end - local_bulk_args->start_time;
    pdc_timestamp_register(pdc_transfer_request_start_all_write_bulk_timestamps, local_bulk_args->start_time,
                           end);
    start = MPI_Wtime();
#endif

    remote_reg_info     = (struct pdc_region_info *)PDC_malloc(sizeof(struct pdc_region_info));
    request_data.n_objs = local_bulk_args->in.n_objs;
    parse_bulk_data(local_bulk_args->data_buf, &request_data, PDC_WRITE);

#ifndef PDC_SERVER_CACHE
    data_server_region_t **temp_ptrs =
        (data_server_region_t **)PDC_malloc(sizeof(data_server_region_t *) * request_data.n_objs);
    for (i = 0; i < request_data.n_objs; ++i) {
        temp_ptrs[i] = PDC_Server_get_obj_region(request_data.obj_id[i]);
        PDC_Server_register_obj_region_by_pointer(temp_ptrs + i, request_data.obj_id[i], 1);
    }
#endif

    for (i = 0; i < request_data.n_objs; ++i) {
        remote_reg_info->ndim   = request_data.remote_ndim[i];
        remote_reg_info->offset = request_data.remote_offset[i];
        remote_reg_info->size   = request_data.remote_length[i];
#ifdef PDC_SERVER_CACHE
        PDC_transfer_request_data_write_out(request_data.obj_id[i], request_data.obj_ndim[i],
                                            request_data.obj_dims[i], remote_reg_info,
                                            (void *)request_data.data_buf[i], request_data.unit[i]);
#else
        PDC_Server_transfer_request_io(request_data.obj_id[i], request_data.obj_ndim[i],
                                       request_data.obj_dims[i], remote_reg_info,
                                       (void *)request_data.data_buf[i], request_data.unit[i], 1);
#endif
        pthread_mutex_lock(&transfer_request_status_mutex);
        PDC_finish_request(local_bulk_args->transfer_request_id[i]);
        pthread_mutex_unlock(&transfer_request_status_mutex);
    }

#ifndef PDC_SERVER_CACHE
    for (i = 0; i < request_data.n_objs; ++i) {
        PDC_Server_unregister_obj_region_by_pointer(temp_ptrs[i], 1);
    }
    temp_ptrs = (data_server_region_t **)PDC_free(temp_ptrs);
#endif

    clean_write_bulk_data(&request_data);
    local_bulk_args->transfer_request_id = (uint64_t *)PDC_free(local_bulk_args->transfer_request_id);
    local_bulk_args->data_buf            = (void *)PDC_free(local_bulk_args->data_buf);
    remote_reg_info                      = (struct pdc_region_info *)PDC_free(remote_reg_info);

    HG_Bulk_free(local_bulk_args->bulk_handle);

    HG_Free_input(local_bulk_args->handle, &(local_bulk_args->in));
    HG_Destroy(local_bulk_args->handle);

    local_bulk_args = (struct transfer_request_all_local_bulk_args *)PDC_free(local_bulk_args);

#ifdef PDC_TIMING
    end = MPI_Wtime();
    pdc_server_timings->PDCreg_transfer_request_inner_write_all_bulk_rpc += end - start;
    pdc_timestamp_register(pdc_transfer_request_inner_write_all_bulk_timestamps, start, end);
#endif
    FUNC_LEAVE(ret);
}

hg_return_t
transfer_request_wait_all_bulk_transfer_cb(const struct hg_cb_info *info)
{
    FUNC_ENTER(NULL);

    struct transfer_request_wait_all_local_bulk_args *local_bulk_args = info->arg;
    transfer_request_wait_all_out_t                   out;

    pdcid_t               transfer_request_id;
    hg_return_t           ret = HG_SUCCESS;
    int                   i, fast_return;
    char *                ptr;
    int *                 handle_ref;
    pdc_transfer_status_t status;

    // free is in PDC_finish_request
    fast_return = 1;
    handle_ref  = (int *)PDC_calloc(1, sizeof(int));
    pthread_mutex_lock(&transfer_request_status_mutex);
    ptr = local_bulk_args->data_buf;
    for (i = 0; i < local_bulk_args->in.n_objs; ++i) {
        transfer_request_id = *((pdcid_t *)ptr);
        ptr += sizeof(pdcid_t);
        status = PDC_check_request(transfer_request_id);
        if (status == PDC_TRANSFER_STATUS_PENDING) {
            PDC_try_finish_request(transfer_request_id, local_bulk_args->handle, handle_ref, 1);
        }
        if (status != PDC_TRANSFER_STATUS_COMPLETE) {
            fast_return = 0;
        }
    }
    pthread_mutex_unlock(&transfer_request_status_mutex);
    if (fast_return) {
        handle_ref = (int *)PDC_free(handle_ref);
        out.ret    = 1;
        ret        = HG_Respond(local_bulk_args->handle, NULL, NULL, &out);
        HG_Free_input(local_bulk_args->handle, &(local_bulk_args->in));
        HG_Destroy(local_bulk_args->handle);
    }
    else {
        HG_Free_input(local_bulk_args->handle, &(local_bulk_args->in));
    }

    local_bulk_args->data_buf = (void *)PDC_free(local_bulk_args->data_buf);

    HG_Bulk_free(local_bulk_args->bulk_handle);

    local_bulk_args = (struct transfer_request_wait_all_local_bulk_args *)PDC_free(local_bulk_args);

#ifdef PDC_TIMING
    double end = MPI_Wtime();

    pdc_server_timings->PDCreg_transfer_request_wait_all_rpc += end - local_bulk_args->start_time;
    pdc_timestamp_register(pdc_transfer_request_wait_all_timestamps, local_bulk_args->start_time, end);
#endif

    FUNC_LEAVE(ret);
}

hg_return_t
transfer_request_bulk_transfer_write_cb(const struct hg_cb_info *info)
{
    FUNC_ENTER(NULL);

    struct transfer_request_local_bulk_args *local_bulk_args = info->arg;
    hg_return_t                              ret_value       = HG_SUCCESS;
    struct pdc_region_info *                 remote_reg_info;
    uint64_t                                 obj_dims[3];

    gettimeofday(&last_cache_activity_timeval_g, NULL);

#ifdef PDC_TIMING
    double end = MPI_Wtime(), start;
    pdc_server_timings->PDCreg_transfer_request_start_write_bulk_rpc += end - local_bulk_args->start_time;
    pdc_timestamp_register(pdc_transfer_request_start_write_bulk_timestamps, local_bulk_args->start_time,
                           end);
    start = MPI_Wtime();
#endif

    remote_reg_info = (struct pdc_region_info *)PDC_malloc(sizeof(struct pdc_region_info));

    remote_reg_info->ndim   = (local_bulk_args->in.remote_region).ndim;
    remote_reg_info->offset = (uint64_t *)PDC_malloc(remote_reg_info->ndim * sizeof(uint64_t));
    remote_reg_info->size   = (uint64_t *)PDC_malloc(remote_reg_info->ndim * sizeof(uint64_t));

    PDC_copy_region_desc((local_bulk_args->in).remote_region.start, remote_reg_info->offset,
                         remote_reg_info->ndim, remote_reg_info->ndim);
    PDC_copy_region_desc((local_bulk_args->in).remote_region.count, remote_reg_info->size,
                         remote_reg_info->ndim, remote_reg_info->ndim);
    PDC_copy_region_desc((local_bulk_args->in).obj_dims, obj_dims, remote_reg_info->ndim,
                         remote_reg_info->ndim);

#ifdef PDC_SERVER_CACHE
    if (PDC_transfer_request_data_write_out(local_bulk_args->in.obj_id, local_bulk_args->in.obj_ndim,
                                            obj_dims, remote_reg_info, (void *)local_bulk_args->data_buf,
                                            local_bulk_args->in.remote_unit) != SUCCEED) {
        PGOTO_ERROR(HG_OTHER_ERROR, "Error with PDC_transfer_request_data_write_out");
    }
#else
    if (PDC_Server_transfer_request_io(local_bulk_args->in.obj_id, local_bulk_args->in.obj_ndim, obj_dims,
                                       remote_reg_info, (void *)local_bulk_args->data_buf,
                                       local_bulk_args->in.remote_unit, 1) != SUCCEED) {
        PGOTO_ERROR(HG_OTHER_ERROR, "Error with PDC_Server_transfer_request_io");
    }
#endif

done:
    pthread_mutex_lock(&transfer_request_status_mutex);
    PDC_finish_request(local_bulk_args->transfer_request_id);
    pthread_mutex_unlock(&transfer_request_status_mutex);
    remote_reg_info = (struct pdc_region_info *)PDC_free(remote_reg_info);

    HG_Bulk_free(local_bulk_args->bulk_handle);
    /* HG_Bulk_free() above only releases the bulk handle -- it does not
     * free the application buffer Mercury received into. Neither the
     * cache path (PDC_transfer_request_data_write_out, which copies the
     * bytes into its own buffer) nor the ordinary storage path
     * (PDC_Server_transfer_request_io) takes ownership of data_buf, so it
     * must be freed here or every successful single-region write leaks
     * it. */
    local_bulk_args->data_buf = (void *)PDC_free(local_bulk_args->data_buf);

#ifdef PDC_TIMING
    end = MPI_Wtime();
    pdc_server_timings->PDCreg_transfer_request_inner_write_bulk_rpc += end - start;
    pdc_timestamp_register(pdc_transfer_request_inner_write_bulk_timestamps, start, end);
#endif
    FUNC_LEAVE(ret_value);
}

hg_return_t
transfer_request_bulk_transfer_read_cb(const struct hg_cb_info *info)
{
    FUNC_ENTER(NULL);

    struct transfer_request_local_bulk_args *local_bulk_args = info->arg;
    hg_return_t                              ret;

#ifdef PDC_TIMING
    double end = MPI_Wtime(), start;
    pdc_server_timings->PDCreg_transfer_request_start_read_bulk_rpc += end - local_bulk_args->start_time;
    pdc_timestamp_register(pdc_transfer_request_start_read_bulk_timestamps, local_bulk_args->start_time, end);
    start = MPI_Wtime();
#endif

    gettimeofday(&last_cache_activity_timeval_g, NULL);

    pthread_mutex_lock(&transfer_request_status_mutex);
    PDC_finish_request(local_bulk_args->transfer_request_id);
    pthread_mutex_unlock(&transfer_request_status_mutex);

    ret = HG_SUCCESS;

    HG_Bulk_free(local_bulk_args->bulk_handle);

#ifdef PDC_TIMING
    end = MPI_Wtime();
    pdc_server_timings->PDCreg_transfer_request_inner_read_bulk_rpc += end - start;
    pdc_timestamp_register(pdc_transfer_request_inner_read_bulk_timestamps, start, end);
#endif
    FUNC_LEAVE(ret);
}

/* static hg_return_t */
// transfer_request_status_cb(hg_handle_t handle)
HG_TEST_RPC_CB(transfer_request_status, handle)
{
    FUNC_ENTER(NULL);

    hg_return_t                   ret_value = HG_SUCCESS;
    transfer_request_status_in_t  in;
    transfer_request_status_out_t out;

    HG_Get_input(handle, &in);

    pthread_mutex_lock(&transfer_request_status_mutex);
    out.status = PDC_check_request(in.transfer_request_id);
    pthread_mutex_unlock(&transfer_request_status_mutex);
    out.ret   = 1;
    ret_value = HG_Respond(handle, NULL, NULL, &out);
    HG_Free_input(handle, &in);
    HG_Destroy(handle);

    FUNC_LEAVE(ret_value);
}

/* static hg_return_t */
// transfer_request_wait_cb(hg_handle_t handle)
HG_TEST_RPC_CB(transfer_request_wait, handle)
{
    FUNC_ENTER(NULL);

    hg_return_t                 ret_value = HG_SUCCESS;
    transfer_request_wait_in_t  in;
    transfer_request_wait_out_t out;
    pdc_transfer_status_t       status;
    int                         fast_return = 0;
    int *                       handle_ref;

#ifdef PDC_TIMING
    double start = MPI_Wtime(), end;
#endif

    HG_Get_input(handle, &in);
    pthread_mutex_lock(&transfer_request_status_mutex);
    status = PDC_check_request(in.transfer_request_id);
    if (status == PDC_TRANSFER_STATUS_PENDING) {
        handle_ref = (int *)PDC_calloc(1, sizeof(int));
        PDC_try_finish_request(in.transfer_request_id, handle, handle_ref, 0);
    }
    else {
        fast_return = 1;
    }
    pthread_mutex_unlock(&transfer_request_status_mutex);
    if (fast_return) {
        out.ret   = 1;
        ret_value = HG_Respond(handle, NULL, NULL, &out);
        HG_Free_input(handle, &in);
        HG_Destroy(handle);
    }
    else {
        HG_Free_input(handle, &in);
    }

#ifdef PDC_TIMING
    end = MPI_Wtime();
    if (in.access_type == PDC_READ) {
        pdc_server_timings->PDCreg_transfer_request_wait_read_rpc += end - start;
        pdc_timestamp_register(pdc_transfer_request_wait_read_timestamps, start, end);
    }
    else {
        pdc_server_timings->PDCreg_transfer_request_wait_write_rpc += end - start;
        pdc_timestamp_register(pdc_transfer_request_wait_write_timestamps, start, end);
    }
#endif

    FUNC_LEAVE(ret_value);
}

/* static hg_return_t */
// transfer_request_wait_all_cb(hg_handle_t handle)
HG_TEST_RPC_CB(transfer_request_wait_all, handle)
{
    FUNC_ENTER(NULL);

    struct transfer_request_wait_all_local_bulk_args *local_bulk_args;
    const struct hg_info *                            info;
    transfer_request_wait_all_in_t                    in;
    hg_return_t                                       ret_value = HG_SUCCESS;

    HG_Get_input(handle, &in);

    info = HG_Get_info(handle);

    local_bulk_args = (struct transfer_request_wait_all_local_bulk_args *)PDC_malloc(
        sizeof(struct transfer_request_wait_all_local_bulk_args));

    local_bulk_args->handle   = handle;
    local_bulk_args->data_buf = PDC_malloc(in.total_buf_size);
    local_bulk_args->in       = in;

#ifdef PDC_TIMING
    local_bulk_args->start_time = MPI_Wtime();
#endif
    // Process this request after we receive all request ID.
    ret_value =
        HG_Bulk_create(info->hg_class, 1, &(local_bulk_args->data_buf), &(local_bulk_args->in.total_buf_size),
                       HG_BULK_READWRITE, &(local_bulk_args->bulk_handle));
    ret_value =
        HG_Bulk_transfer(info->context, transfer_request_wait_all_bulk_transfer_cb, local_bulk_args,
                         HG_BULK_PULL, info->addr, in.local_bulk_handle, 0, local_bulk_args->bulk_handle, 0,

                         local_bulk_args->in.total_buf_size, HG_OP_ID_IGNORE);

    FUNC_LEAVE(ret_value);
}

/* static hg_return_t */
// transfer_request_all_cb(hg_handle_t handle)
HG_TEST_RPC_CB(transfer_request_all, handle)
{
    FUNC_ENTER(NULL);

    struct transfer_request_all_local_bulk_args *local_bulk_args;
    const struct hg_info *                       info;
    transfer_request_all_in_t                    in;
    transfer_request_all_out_t                   out;
    hg_return_t                                  ret_value = HG_SUCCESS;
    int                                          i;
    char                                         cur_time[64];

#ifdef PDC_TIMING
    double start = MPI_Wtime(), end;
#endif

    HG_Get_input(handle, &in);

    gettimeofday(&last_cache_activity_timeval_g, NULL);

    info            = HG_Get_info(handle);
    local_bulk_args = (struct transfer_request_all_local_bulk_args *)PDC_malloc(
        sizeof(struct transfer_request_all_local_bulk_args));

    // Read will return to client in the first call back (after metadata for region request is received)
    local_bulk_args->handle              = handle;
    local_bulk_args->data_buf            = PDC_malloc(in.total_buf_size);
    local_bulk_args->in                  = in;
    local_bulk_args->transfer_request_id = (uint64_t *)PDC_malloc(sizeof(uint64_t) * in.n_objs);

    // [Tang]TODO is this necessary?
    /* pthread_mutex_lock(&transfer_request_id_mutex); */
    for (i = 0; i < in.n_objs; ++i) {
        local_bulk_args->transfer_request_id[i] = PDC_transfer_request_id_register();
    }
    /* pthread_mutex_unlock(&transfer_request_id_mutex); */

    pthread_mutex_lock(&transfer_request_status_mutex);
    // Metadata ID is in ascending order. We only need to return the first value, the client knows the size.
    for (i = 0; i < in.n_objs; ++i) {
        PDC_commit_request(local_bulk_args->transfer_request_id[i]);
    }
    out.metadata_id = local_bulk_args->transfer_request_id[0];
    pthread_mutex_unlock(&transfer_request_status_mutex);

#ifdef PDC_TIMING
    local_bulk_args->start_time = MPI_Wtime();
#endif
    if (in.access_type == PDC_WRITE) {
        // Write operation receives everything in the callback, so we can free the handle and respond to user
        // here.
        ret_value = HG_Bulk_create(info->hg_class, 1, &(local_bulk_args->data_buf),
                                   &(local_bulk_args->in.total_buf_size), HG_BULK_READWRITE,
                                   &(local_bulk_args->bulk_handle));

        ret_value =
            HG_Bulk_transfer(info->context, transfer_request_all_bulk_transfer_write_cb, local_bulk_args,
                             HG_BULK_PULL, info->addr, in.local_bulk_handle, 0, local_bulk_args->bulk_handle,
                             0, local_bulk_args->in.total_buf_size, HG_OP_ID_IGNORE);
    }
    else {
        // Read operation has to receive region metadata first. There will be another bulk transfer triggered
        // in the callback.
        ret_value = HG_Bulk_create(info->hg_class, 1, &(local_bulk_args->data_buf),
                                   &(local_bulk_args->in.total_buf_size), HG_BULK_READWRITE,
                                   &(local_bulk_args->bulk_handle));
        ret_value =
            HG_Bulk_transfer(info->context, transfer_request_all_bulk_transfer_read_cb, local_bulk_args,
                             HG_BULK_PULL, info->addr, in.local_bulk_handle, 0, local_bulk_args->bulk_handle,
                             0, local_bulk_args->in.total_buf_size, HG_OP_ID_IGNORE);
    }

    out.ret   = 1;
    ret_value = HG_Respond(handle, NULL, NULL, &out);

#ifdef PDC_TIMING
    end = MPI_Wtime();
    if (in.access_type == PDC_READ) {
        pdc_server_timings->PDCreg_transfer_request_start_all_read_rpc += end - start;
        pdc_timestamp_register(pdc_transfer_request_start_all_read_timestamps, start, end);
    }
    else {
        pdc_server_timings->PDCreg_transfer_request_start_all_write_rpc += end - start;
        pdc_timestamp_register(pdc_transfer_request_start_all_write_timestamps, start, end);
    }
#endif
    FUNC_LEAVE(ret_value);
}

hg_return_t
transfer_request_metadata_query_bulk_transfer_cb(const struct hg_cb_info *info)
{
    FUNC_ENTER(NULL);

    struct transfer_request_metadata_query_local_bulk_args *local_bulk_args = info->arg;
    hg_return_t                                             ret             = HG_SUCCESS;
    transfer_request_metadata_query_out_t                   out;

    out.query_id =
        transfer_request_metadata_query_parse(local_bulk_args->in.n_objs, (char *)local_bulk_args->data_buf,
                                              local_bulk_args->in.is_write, &(out.total_buf_size));
    local_bulk_args->data_buf = (void *)PDC_free(local_bulk_args->data_buf);
    out.ret                   = 1;
    ret                       = HG_Respond(local_bulk_args->handle, NULL, NULL, &out);
    HG_Bulk_free(local_bulk_args->bulk_handle);
    HG_Destroy(local_bulk_args->handle);

    FUNC_LEAVE(ret);
}

/* static hg_return_t */
// transfer_request_metadata_query_cb(hg_handle_t handle)

HG_TEST_RPC_CB(transfer_request_metadata_query, handle)
{
    FUNC_ENTER(NULL);

    struct transfer_request_metadata_query_local_bulk_args *local_bulk_args;
    const struct hg_info *                                  info;
    transfer_request_metadata_query_in_t                    in;

    hg_return_t ret_value = HG_SUCCESS;

    HG_Get_input(handle, &in);
    info            = HG_Get_info(handle);
    local_bulk_args = (struct transfer_request_metadata_query_local_bulk_args *)PDC_malloc(
        sizeof(struct transfer_request_metadata_query_local_bulk_args));

    local_bulk_args->data_buf = PDC_malloc(in.total_buf_size);
    local_bulk_args->in       = in;
    local_bulk_args->handle   = handle;
    ret_value = HG_Bulk_create(info->hg_class, 1, &(local_bulk_args->data_buf), &(in.total_buf_size),
                               HG_BULK_READWRITE, &(local_bulk_args->bulk_handle));
    if (ret_value != HG_SUCCESS) {
        LOG_ERROR("Error at HG_TEST_RPC_CB(transfer_request, handle)\n");
    }

    // This is the actual data transfer. When transfer is finished, we are heading our way to the function
    // transfer_request_bulk_transfer_cb.
    ret_value = HG_Bulk_transfer(info->context, transfer_request_metadata_query_bulk_transfer_cb,
                                 local_bulk_args, HG_BULK_PULL, info->addr, in.local_bulk_handle, 0,
                                 local_bulk_args->bulk_handle, 0, in.total_buf_size, HG_OP_ID_IGNORE);

    HG_Free_input(handle, &in);

    FUNC_LEAVE(ret_value);
}

hg_return_t
transfer_request_metadata_query2_bulk_transfer_cb(const struct hg_cb_info *info)
{
    FUNC_ENTER(NULL);

    struct transfer_request_metadata_query2_local_bulk_args *local_bulk_args = info->arg;
    hg_return_t                                              ret             = HG_SUCCESS;
    transfer_request_metadata_query2_out_t                   out;

    out.ret                   = 1;
    local_bulk_args->data_buf = (void *)PDC_free(local_bulk_args->data_buf);
    ret                       = HG_Respond(local_bulk_args->handle, NULL, NULL, &out);

    HG_Bulk_free(local_bulk_args->bulk_handle);
    HG_Destroy(local_bulk_args->handle);

    FUNC_LEAVE(ret);
}

/* static hg_return_t */
// transfer_request_metadata_query2_cb(hg_handle_t handle)

HG_TEST_RPC_CB(transfer_request_metadata_query2, handle)
{
    FUNC_ENTER(NULL);

    struct transfer_request_metadata_query2_local_bulk_args *local_bulk_args;
    const struct hg_info *                                   info;
    transfer_request_metadata_query2_in_t                    in;

    hg_return_t ret_value = HG_SUCCESS;

    HG_Get_input(handle, &in);

    info            = HG_Get_info(handle);
    local_bulk_args = (struct transfer_request_metadata_query2_local_bulk_args *)PDC_malloc(
        sizeof(struct transfer_request_metadata_query2_local_bulk_args));

    local_bulk_args->handle = handle;

    // Retrieve the data buffer to be sent to client
    transfer_request_metadata_query_lookup_query_buf(in.query_id, (char **)&(local_bulk_args->data_buf));
    ret_value = HG_Bulk_create(info->hg_class, 1, &(local_bulk_args->data_buf), &(in.total_buf_size),
                               HG_BULK_READWRITE, &(local_bulk_args->bulk_handle));
    if (ret_value != HG_SUCCESS) {
        LOG_ERROR("Error at HG_TEST_RPC_CB(transfer_request, handle)\n");
    }

    // This is the actual data transfer. When transfer is finished, we are heading our way to the function
    // transfer_request_bulk_transfer_cb.
    ret_value = HG_Bulk_transfer(info->context, transfer_request_metadata_query2_bulk_transfer_cb,
                                 local_bulk_args, HG_BULK_PUSH, info->addr, in.local_bulk_handle, 0,
                                 local_bulk_args->bulk_handle, 0, in.total_buf_size, HG_OP_ID_IGNORE);

    HG_Free_input(handle, &in);

    FUNC_LEAVE(ret_value);
}

HG_TEST_RPC_CB(transfer_request, handle)
{
    FUNC_ENTER(NULL);

    hg_return_t                              ret_value = HG_SUCCESS;
    transfer_request_in_t                    in;
    transfer_request_out_t                   out;
    struct transfer_request_local_bulk_args *local_bulk_args;
    size_t                                   total_mem_size;
    const struct hg_info *                   info;
    struct pdc_region_info *                 remote_reg_info;
    uint64_t                                 obj_dims[3];

#ifdef PDC_TIMING
    double start = MPI_Wtime(), end;
#endif

    gettimeofday(&last_cache_activity_timeval_g, NULL);

    HG_Get_input(handle, &in);

    info = HG_Get_info(handle);
    total_mem_size =
        PDC_get_region_desc_size_bytes(in.remote_region.count, in.remote_unit, in.remote_region.ndim);

    out.metadata_id = PDC_transfer_request_id_register();
    pthread_mutex_lock(&transfer_request_status_mutex);
    PDC_commit_request(out.metadata_id);
    pthread_mutex_unlock(&transfer_request_status_mutex);

    local_bulk_args = (struct transfer_request_local_bulk_args *)PDC_malloc(
        sizeof(struct transfer_request_local_bulk_args));
    local_bulk_args->handle              = handle;
    local_bulk_args->total_mem_size      = total_mem_size;
    local_bulk_args->data_buf            = PDC_malloc(total_mem_size);
    local_bulk_args->in                  = in;
    local_bulk_args->transfer_request_id = out.metadata_id;
#ifdef PDC_TIMING
    local_bulk_args->start_time = MPI_Wtime();
#endif
    out.ret   = 1;
    ret_value = HG_Respond(handle, NULL, NULL, &out);
    if (in.access_type == PDC_WRITE) {
        if (in.pdc_tf_pkg.json_filepath != NULL && strlen(in.pdc_tf_pkg.json_filepath) > 0) {
            LOG_DEBUG("RPC recieved region transfer with attached graph\n");

            LOG_DEBUG("Region transfer json filepath: %s\n", in.pdc_tf_pkg.json_filepath);
            LOG_DEBUG("Region transfer current state: %s\n", in.pdc_tf_pkg.cur_state);
            LOG_DEBUG("Region transfer client state: %s\n", in.pdc_tf_pkg.client_state);
            LOG_DEBUG("Region transfer stored state: %s\n", in.pdc_tf_pkg.store_state);

            if (PDCtf_store_json_mapping(in.obj_id, in.pdc_tf_pkg.json_filepath, in.pdc_tf_pkg.cur_state,
                                         in.pdc_tf_pkg.client_state, in.pdc_tf_pkg.store_state,
                                         in.remote_region.start, in.remote_region.count,
                                         in.remote_region.ndim, in.pdc_tf_pkg.pdc_var_type) != SUCCEED) {
                PGOTO_ERROR(HG_OTHER_ERROR, "Failed to PDCtf_store_json_mapping\n");
            }
        }
        else {
            in.pdc_tf_pkg.json_filepath = NULL;
            in.pdc_tf_pkg.cur_state     = NULL;
            in.pdc_tf_pkg.store_state   = NULL;
        }

        if (in.an_pkg.json_filepath != NULL && strlen(in.an_pkg.json_filepath) > 0) {
            LOG_DEBUG("RPC received region transfer with attached analysis graph (%u states)\n",
                      in.an_pkg.num_entries);

            for (uint32_t an_i = 0; an_i < in.an_pkg.num_entries; an_i++) {
                pdc_an_pkg_entry_t *an_e = &in.an_pkg.entries[an_i];
                if (an_e->state_name == NULL || strlen(an_e->state_name) == 0)
                    continue;

                if (PDCan_store_attach_mapping(in.an_pkg.json_filepath, an_e->state_name,
                                               (pdcid_t)an_e->obj_id, an_e->offset, an_e->size, an_e->ndim,
                                               an_e->obj_ndim, an_e->obj_dims,
                                               (pdc_var_type_t)an_e->pdc_var_type) != SUCCEED) {
                    PGOTO_ERROR(HG_OTHER_ERROR, "Failed to PDCan_store_attach_mapping\n");
                }
                if (an_e->tf_json_filepath != NULL && strlen(an_e->tf_json_filepath) > 0) {
                    /* Every binding of the graph is sent with every write, so most of these regions are
                     * not the one being written and may already be stored transformed: pass no cur_state
                     * to keep the one they have. */
                    if (PDCtf_store_json_mapping(an_e->obj_id, an_e->tf_json_filepath, NULL,
                                                 an_e->tf_client_state, an_e->tf_store_state, an_e->offset,
                                                 an_e->size, an_e->ndim, an_e->pdc_var_type) != SUCCEED) {
                        PGOTO_ERROR(HG_OTHER_ERROR,
                                    "Failed to PDCtf_store_json_mapping (analysis composition)\n");
                    }
                }
            }
        }

        ret_value = HG_Bulk_create(info->hg_class, 1, &(local_bulk_args->data_buf),
                                   (const hg_size_t *)&(local_bulk_args->total_mem_size), HG_BULK_READWRITE,
                                   &(local_bulk_args->bulk_handle));
        if (ret_value != HG_SUCCESS)
            PGOTO_ERROR(ret_value, "Error with HG_Bulk_create");

        // This is the actual data transfer. When transfer is finished, we are heading our way to the function
        // transfer_request_bulk_transfer_cb.
        ret_value = HG_Bulk_transfer(info->context, transfer_request_bulk_transfer_write_cb, local_bulk_args,
                                     HG_BULK_PULL, info->addr, in.local_bulk_handle, 0,
                                     local_bulk_args->bulk_handle, 0, total_mem_size, HG_OP_ID_IGNORE);
        if (ret_value != HG_SUCCESS)
            PGOTO_ERROR(ret_value, "Error with HG_Bulk_transfer");
    }
    else {
        remote_reg_info         = (struct pdc_region_info *)PDC_malloc(sizeof(struct pdc_region_info));
        remote_reg_info->ndim   = (in.remote_region).ndim;
        remote_reg_info->offset = (uint64_t *)PDC_malloc(remote_reg_info->ndim * sizeof(uint64_t));
        remote_reg_info->size   = (uint64_t *)PDC_malloc(remote_reg_info->ndim * sizeof(uint64_t));

        PDC_copy_region_desc((in.remote_region).start, remote_reg_info->offset, remote_reg_info->ndim,
                             remote_reg_info->ndim);
        PDC_copy_region_desc((in.remote_region).count, remote_reg_info->size, remote_reg_info->ndim,
                             remote_reg_info->ndim);
        PDC_copy_region_desc((local_bulk_args->in).obj_dims, obj_dims, remote_reg_info->ndim,
                             remote_reg_info->ndim);

        if (in.an_pkg.json_filepath != NULL && strlen(in.an_pkg.json_filepath) > 0) {
            LOG_DEBUG("RPC received region read with attached analysis graph (%u states)\n",
                      in.an_pkg.num_entries);

            /* Must register before the read below: this is how an output
             * state's binding reaches the server at all (an output is
             * never client-written, only ever read -- see
             * docs/design/region_analysis.md), and PDC_Server_transfer_request_io's
             * read-triggered hook (PDC_Server_data_io_region_analysis)
             * only recognizes this region as a bound analysis output once
             * the binding below exists. */
            for (uint32_t an_i = 0; an_i < in.an_pkg.num_entries; an_i++) {
                pdc_an_pkg_entry_t *an_e = &in.an_pkg.entries[an_i];
                if (an_e->state_name == NULL || strlen(an_e->state_name) == 0)
                    continue;

                if (PDCan_store_attach_mapping(in.an_pkg.json_filepath, an_e->state_name,
                                               (pdcid_t)an_e->obj_id, an_e->offset, an_e->size, an_e->ndim,
                                               an_e->obj_ndim, an_e->obj_dims,
                                               (pdc_var_type_t)an_e->pdc_var_type) != SUCCEED) {
                    PGOTO_ERROR(HG_OTHER_ERROR, "Failed to PDCan_store_attach_mapping\n");
                }
                if (an_e->tf_json_filepath != NULL && strlen(an_e->tf_json_filepath) > 0) {
                    /* This branch handles READ RPCs (see the enclosing
                     * if (in.access_type == PDC_WRITE) at the top of this
                     * function) -- cur_state must be tf_store_state here,
                     * matching PDC_Client_transfer_request's own
                     * access_type == PDC_READ branch
                     * (pdc_client_connect.c), not tf_client_state (that's
                     * the WRITE branch's convention, a few lines up in
                     * this same function). Passing tf_client_state here
                     * made cur_state ("decompressed") equal
                     * desired_state/client_state ("decompressed") in
                     * PDC_Server_data_io_region_per_file_transformations,
                     * so it looked like no transform was needed and
                     * PDCtf_exec_graph (the decompression) never ran --
                     * even though PDCan_exec_graph's write had genuinely
                     * left the data compressed on disk. */
                    if (PDCtf_store_json_mapping(an_e->obj_id, an_e->tf_json_filepath, an_e->tf_store_state,
                                                 an_e->tf_client_state, an_e->tf_store_state, an_e->offset,
                                                 an_e->size, an_e->ndim, an_e->pdc_var_type) != SUCCEED) {
                        PGOTO_ERROR(HG_OTHER_ERROR,
                                    "Failed to PDCtf_store_json_mapping (analysis composition)\n");
                    }
                }
            }
        }

#ifdef PDC_SERVER_CACHE
        if (PDC_transfer_request_data_read_from(in.obj_id, in.obj_ndim, obj_dims, remote_reg_info,
                                                (void *)local_bulk_args->data_buf,
                                                in.remote_unit) != SUCCEED) {
            PGOTO_ERROR(HG_OTHER_ERROR, "Error with PDC_transfer_request_data_read_from");
        }
#else
        if (PDC_Server_transfer_request_io(in.obj_id, in.obj_ndim, obj_dims, remote_reg_info,
                                           (void *)local_bulk_args->data_buf, in.remote_unit, 0) != SUCCEED) {
            PGOTO_ERROR(HG_OTHER_ERROR, "Error with PDC_Server_transfer_request_io");
        }
#endif
        ret_value = HG_Bulk_create(info->hg_class, 1, &(local_bulk_args->data_buf),
                                   (const hg_size_t *)&(local_bulk_args->total_mem_size), HG_BULK_READWRITE,
                                   &(local_bulk_args->bulk_handle));
        if (ret_value != HG_SUCCESS)
            PGOTO_ERROR(ret_value, "Error with HG_Bulk_create");

        // This is the actual data transfer
        ret_value = HG_Bulk_transfer(info->context, transfer_request_bulk_transfer_read_cb, local_bulk_args,
                                     HG_BULK_PUSH, info->addr, in.local_bulk_handle, 0,
                                     local_bulk_args->bulk_handle, 0, total_mem_size, HG_OP_ID_IGNORE);
        if (ret_value != HG_SUCCESS)
            PGOTO_ERROR(ret_value, "Error with HG_Bulk_transfer");

        remote_reg_info = (struct pdc_region_info *)PDC_free(remote_reg_info);
    }

done:
    HG_Free_input(handle, &in);
    HG_Destroy(handle);

#ifdef PDC_TIMING
    end = MPI_Wtime();
    if (in.access_type == PDC_READ) {
        pdc_server_timings->PDCreg_transfer_request_start_read_rpc += end - start;
        pdc_timestamp_register(pdc_transfer_request_start_read_timestamps, start, end);
    }
    else {
        pdc_server_timings->PDCreg_transfer_request_start_write_rpc += end - start;
        pdc_timestamp_register(pdc_transfer_request_start_write_timestamps, start, end);
    }
#endif
    FUNC_LEAVE(ret_value);
}

#endif