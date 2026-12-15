#!/bin/bash
# Offline verification helper for pdc_ls against a BULKI metadata checkpoint tree.
# Expects pdc_tmp/ to already contain metadata_checkpoint.* from a prior server close.

set -euo pipefail

if [ ! -x ./pdc_ls ]; then
    echo "pdc_ls not found or not executable in $(pwd)" >&2
    exit 2
fi

if [ ! -d pdc_tmp ]; then
    echo "pdc_tmp directory not found; checkpoint was not created" >&2
    exit 3
fi

echo "=== pdc_ls summary ==="
summary_out=$(./pdc_ls pdc_tmp -s)
echo "$summary_out"

# Require non-zero containers and objects in the summary string.
echo "$summary_out" | grep -E 'pdc_ls found: [1-9][0-9]* containers, [1-9][0-9]* objects' >/dev/null

echo "=== pdc_ls object names ==="
names_out=$(./pdc_ls pdc_tmp -ln)
echo "$names_out"

# obj_put_data seeds o1_<rank> and o2_<rank>; serial rank is 0.
echo "$names_out" | grep -E 'o1_0' >/dev/null
echo "$names_out" | grep -E 'o2_0' >/dev/null

echo "pdc_ls checkpoint verification succeeded"
exit 0
