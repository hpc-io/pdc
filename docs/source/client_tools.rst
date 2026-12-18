.. _client_tools:

**5.** Client Tools
===================

The PDC Client Tools provide a set of command-line utilities for interacting with 
PDC metadata and datasets. These tools allow users to inspect metadata checkpoints, 
import data from HDF5 files into PDC, and export PDC checkpoints to external formats. 
They are intended to simplify common client-side operations and to provide insight 
into the contents and organization of PDC-managed objects. This section describes 
how to build the tools and details the primary commands available to users.

Server metadata checkpoints are stored in the **BULKI** format under the PDC temporary
directory (typically :code:`pdc_tmp`). Per-server files use the layout
:code:`pdc_tmp/<rank>/metadata_checkpoint.<rank>` (for example
:code:`pdc_tmp/0/metadata_checkpoint.0`). :ref:`pdc_ls` and :ref:`pdc_export` discover
checkpoint files in that layout when given a directory.

**5.1** Building PDC Tools
--------------------------

Build the tools as part of the top-level PDC CMake build. After configuring and building
the project, the tool binaries (including :code:`pdc_ls`, :code:`pdc_import`, and
:code:`pdc_export`) are produced in the build output :code:`bin` directory.

.. code-block:: Bash

        $ cmake -S . -B build
        $ cmake --build build

**5.2** PDC Tool Commands
-------------------------

- :ref:`pdc_ls` - List objects in a PDC metadata checkpoint or directory of checkpoints.
- :ref:`pdc_import` - Import HDF5 files into PDC by converting them to a PDC checkpoint.
- :ref:`pdc_export` - Export a PDC metadata checkpoint to a specified file format (currently HDF5).

pdc_ls
~~~~~~

.. _pdc_ls:

Takes in a directory containing PDC metadata checkpoints or an individual metadata
checkpoint file and outputs information on objects saved in the checkpoint(s).
:code:`pdc_ls` is an **offline** tool: it reads BULKI checkpoint files directly and
does not require a running PDC server.

Usage: :code:`./pdc_ls <checkpoint> <additional arguments>`:

Arguments:

- :code:`-json <filename>`: Save the output to a specified file <filename> in JSON format.
- :code:`-n <objectname>`: Only display objects with a specific object name <objectname>. Regex matching of object names is supported.
- :code:`-i <objectid>`: Only display objects with a specific object ID <objectid>. Regex matching of object IDs is supported.
- :code:`-ln`: List all object names as an additional field in the output.
- :code:`-li`: List all object IDs as an additional field in the output.
- :code:`-s`: Display summary statistics (number of objects, containers, regions) as an additional field in the output.

Objects with an in-flight transformation graph attached have an additional
:code:`transformations` field, with one entry per data server holding transformed regions:

- :code:`graph`: Path of the JSON graph definition. :code:`pdc_ls` does not open this file.
- :code:`regions`: The transformed regions. :code:`offset`, :code:`size` and :code:`data_type` describe the region as the application sees it, :code:`stored_size` and :code:`stored_data_type` describe the transformed data in storage, and :code:`cur_state`, :code:`client_state` and :code:`store_state` are graph state names.
- :code:`params`: Parameters the graph's functions and states saved for a region. Only their size is shown, since the contents are private to the transformation.

Examples:

.. code-block:: Bash

    $ ./pdc_ls pdc_tmp -n id.*
    [INFO] File [pdc_tmp/0/metadata_checkpoint.0] last modified at: Fri Mar 11 14:19:13 2022

    {
        "cont_id: 1000000": [
            {
                "obj_id": 1000007,
                "app_name": "VPICIO",
                "obj_name": "id11",
                "user_id": 0,
                "tags": "ag0=1",
                "data_type": "PDC_INT",
                "num_dims": 1,
                "dims": [8388608],
                "time_step": 0,
                "region_list_info": [
                    {
                        "storage_loc": "/user/pdc_data/1000007/server0/s0000.bin",
                        "offset": 33554432,
                        "num_dims": 1,
                        "start": [0],
                        "count": [8388608],
                        "unit_size": 4,
                        "data_loc_type": "PDC_NONE"
                    }
                ]
            },
            {
                "obj_id": 1000008,
                "app_name": "VPICIO",
                "obj_name": "id22",
                "user_id": 0,
                "tags": "ag0=1",
                "data_type": "PDC_INT",
                "num_dims": 1,
                "dims": [8388608],
                "time_step": 0,
                "region_list_info": [
                    {
                        "storage_loc": "/user/pdc_data/1000008/server0/s0000.bin",
                        "offset": 33554432,
                        "num_dims": 1,
                        "start": [0],
                        "count": [8388608],
                        "unit_size": 4,
                        "data_loc_type": "PDC_NONE"
                    }
                ]
            }
        ]
    }

.. code-block:: Bash

    $ ./pdc_ls pdc_tmp -n obj-var-p.* -ln -li
    [INFO] File [pdc_tmp/0/metadata_checkpoint.0] last modified at: Fri Mar 11 14:19:13 2022

    {
        "cont_id: 1000000": [
            {
                "obj_id": 1000004,
                "app_name": "VPICIO",
                "obj_name": "obj-var-pxx",
                "user_id": 0,
                "tags": "ag0=1",
                "data_type": "PDC_FLOAT",
                "num_dims": 1,
                "dims": [8388608],
                "time_step": 0,
                "region_list_info": [
                    {
                        "storage_loc": "/user/pdc_data/1000004/server0/s0000.bin",
                        "offset": 33554432,
                        "num_dims": 1,
                        "start": [0],
                        "count": [8388608],
                        "unit_size": 4,
                        "data_loc_type": "PDC_NONE"
                    }
                ]
            },
            {
                "obj_id": 1000005,
                "app_name": "VPICIO",
                "obj_name": "obj-var-pyy",
                "user_id": 0,
                "tags": "ag0=1",
                "data_type": "PDC_FLOAT",
                "num_dims": 1,
                "dims": [8388608],
                "time_step": 0,
                "region_list_info": [
                    {
                        "storage_loc": "/user/pdc_data/1000005/server0/s0000.bin",
                        "offset": 33554432,
                        "num_dims": 1,
                        "start": [0],
                        "count": [8388608],
                        "unit_size": 4,
                        "data_loc_type": "PDC_NONE"
                    }
                ]
            },
            {
                "obj_id": 1000006,
                "app_name": "VPICIO",
                "obj_name": "obj-var-pzz",
                "user_id": 0,
                "tags": "ag0=1",
                "data_type": "PDC_FLOAT",
                "num_dims": 1,
                "dims": [8388608],
                "time_step": 0,
                "region_list_info": [
                    {
                        "storage_loc": "/user/pdc_data/1000006/server0/s0000.bin",
                        "offset": 33554432,
                        "num_dims": 1,
                        "start": [0],
                        "count": [8388608],
                        "unit_size": 4,
                        "data_loc_type": "PDC_NONE"
                    }
                ]
            }
        ],
        "all_obj_names": ["obj-var-pxx", "obj-var-pyy", "obj-var-pzz"],
        "all_obj_ids": [1000004, 1000005, 1000006]
    }

pdc_import
~~~~~~~~~~

.. _pdc_import:

Takes in file containing line-separated paths to HDF5 files and converts those HDF5 files to a PDC checkpoint.

Usage: :code:`./pdc_import <file_list> <additional arguments>`:

Arguments:

- :code:`-a <appname>`: Uses the specified <appname> as application name when creating PDC objects.
- :code:`-o`: Specifies whether or not to overwrite pre-existing PDC objects when writing a PDC object that already exists.

Examples:

.. code-block:: Bash

    $ srun -N 1 -n 1 -c 2 --mem=25600 --cpu_bind=cores --gres=craynetwork:1 --overlap /path/to/pdc_server &
    ==PDC_SERVER[0]: using [./pdc_tmp/] as tmp dir, 1 OSTs, 1 OSTs per data file, 0% to BB
    ==PDC_SERVER[0]: using ofi+tcp
    ==PDC_SERVER[0]: without multi-thread!
    ==PDC_SERVER[0]: Read cache enabled!
    ==PDC_SERVER[0]: Successfully established connection to 0 other PDC servers
    ==PDC_SERVER[0]: Server ready!

    $ srun -N 1 -n 1 -c 2 --mem=25600 --cpu_bind=cores --gres=craynetwork:1 --overlap ./pdc_import file_names_list
    ==PDC_CLIENT: PDC_DEBUG set to 0!
    ==PDC_CLIENT[0]: Found 1 PDC Metadata servers, running with 1 PDC clients
    ==PDC_CLIENT: using ofi+tcp
    ==PDC_CLIENT[0]: Client lookup all servers at start time!
    ==PDC_CLIENT[0]: using [./pdc_tmp] as tmp dir, 1 clients per server
    Running with 1 clients, 1 files
    Importer 0: I will import 1 files
    Importer 0: [../../test.h5] 
    Importer 0: processing [../../test.h5]
    Importer 0: Created container [/]

    ==PDC_SERVER[0]: Checkpoint file [./pdc_tmp/0/metadata_checkpoint.0]
    Import 8 datasets with 1 ranks took 0.93 seconds.

pdc_export
~~~~~~~~~~

.. _pdc_export:

Converts a PDC metadata checkpoint to a file of the specified format. Currently only
HDF5 is supported. :code:`pdc_export` reads object metadata from BULKI checkpoint
files, then uses the PDC client API to transfer object data into HDF5 datasets.
A **running PDC server** is therefore required (typically restarted from the same
checkpoint directory before export).

Usage: :code:`./pdc_export <checkpoint> <additional arguments>`:

Arguments:

- :code:`-f <format>`: Uses the specified export <format>. Currently only supports HDF5 exports.

Examples:

.. code-block:: Bash

    $ srun -N 1 -n 1 -c 2 --mem=25600 --cpu_bind=cores --gres=craynetwork:1 --overlap /path/to/pdc_server restart &
    ==PDC_SERVER[0]: using [./pdc_tmp/] as tmp dir, 1 OSTs, 1 OSTs per data file, 0% to BB
    ==PDC_SERVER[0]: using ofi+tcp
    ==PDC_SERVER[0]: without multi-thread!
    ==PDC_SERVER[0]: Read cache enabled!
    ==PDC_SERVER[0]: Successfully established connection to 0 other PDC servers
    ==PDC_SERVER[0]: Server ready!

    $ srun -N 1 -n 1 -c 2 --mem=25600 --cpu_bind=cores --gres=craynetwork:1 --overlap ./pdc_export pdc_tmp -f hdf5
    ==PDC_CLIENT: PDC_DEBUG set to 0!
    ==PDC_CLIENT[0]: Found 1 PDC Metadata servers, running with 1 PDC clients
    ==PDC_CLIENT: using ofi+tcp
    ==PDC_CLIENT[0]: Client lookup all servers at start time!
    ==PDC_CLIENT[0]: using [./pdc_tmp] as tmp dir, 1 clients per server
    [INFO] File [pdc_tmp/0/metadata_checkpoint.0] last modified at: Mon May  9 06:17:18 2022

    POSIX read from file offset 117478480, region start = 0, region size = 8388608
    POSIX read from file offset 130024208, region start = 0, region size = 8388608
    POSIX read from file offset 130057104, region start = 0, region size = 8388608
    POSIX read from file offset 130056720, region start = 0, region size = 8388608
    POSIX read from file offset 130023696, region start = 0, region size = 8388608
    POSIX read from file offset 130056592, region start = 0, region size = 8388608
    POSIX read from file offset 130056720, region start = 0, region size = 8388608
    POSIX read from file offset 130023696, region start = 0, region size = 8388608

.. warning::

    PDC tools currently do not support compound data types and will have unexpected 
    behavior when attempting to work with compound data types.
