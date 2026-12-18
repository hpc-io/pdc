#!/bin/bash
# Offline verification helper for pdc_ls against a checkpoint with transformed regions.
# Expects pdc_tmp/ to hold the checkpoint of "transform_checkpoint write zfp.json".

set -euo pipefail

if [ ! -x ./pdc_ls ]; then
    echo "pdc_ls not found or not executable in $(pwd)" >&2
    exit 2
fi

rm -f pdc_ls_transform.json
./pdc_ls pdc_tmp -n transform_obj -json pdc_ls_transform.json
cat pdc_ls_transform.json

# cJSON prints tabs and newlines; drop them so a region can be matched as a whole.
out=$(tr -d '[:space:]' < pdc_ls_transform.json)
rm -f pdc_ls_transform.json

check() {
    if ! grep -qE "$1" <<< "$out"; then
        echo "pdc_ls output does not match: $1" >&2
        exit 1
    fi
}

check '"obj_name":"transform_obj"'
check '"transformations":\[\{"graph":"[^"]*zfp\.json"'
for offset in 0 1024; do
    check '"client_state":"decompressed","store_state":"compressed","data_type":"PDC_INT","offset":\['$offset'\],"size":\[1024\],"stored_data_type":"[A-Z0-9_]+","stored_size":\[[1-9][0-9]*\]'
done

echo "pdc_ls transformation verification succeeded"
exit 0
