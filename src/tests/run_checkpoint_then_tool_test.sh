#!/bin/bash
# Seed metadata with a live server, checkpoint on shutdown, then run an offline tool
# against pdc_tmp without starting the server again.
#
# Usage:
#   ./run_checkpoint_then_tool_test.sh \
#       "<online_seed_exe> [args...]" \
#       "<offline_tool_exe> [args...]"
#
# Example:
#   ./run_checkpoint_then_tool_test.sh \
#       "./obj_put_data" \
#       "./pdc_ls_checkpoint_verify.sh"

run_cmd=""

if [[ "$SUPERCOMPUTER" == "perlmutter" ]]; then
    run_cmd="srun -n 1 --mem=25600 --cpu_bind=cores --overlap"
fi

if [ $# -lt 2 ]; then
    echo "Usage: $0 \"<online_seed_exe> [args...]\" \"<offline_tool_exe> [args...]\""
    exit -1
fi

online_args="$1"
offline_args="$2"

read -ra online_parts <<< "$online_args"
online_exe="${online_parts[0]}"
online_params="${online_parts[@]:1}"

read -ra offline_parts <<< "$offline_args"
offline_exe="${offline_parts[0]}"
offline_params="${offline_parts[@]:1}"

if [ ! -x "$online_exe" ]; then
    echo "online seed: $online_exe not found or not an executable" && exit -2
fi
if [ ! -x "$offline_exe" ]; then
    echo "offline tool: $offline_exe not found or not an executable" && exit -2
fi

rm -rf pdc_data pdc_tmp

echo "$run_cmd ./pdc_server &"
$run_cmd "./pdc_server" &
sleep 1

echo "seeding: $online_exe $online_params"
$run_cmd $online_exe $online_params
ret="$?"
if [ "$ret" -ne 0 ]; then
    echo "$run_cmd ./close_server"
    $run_cmd "./close_server"
    exit "$ret"
fi

echo "$run_cmd ./close_server"
$run_cmd "./close_server"

# Offline tool: no server. Checkpoint files should already be under pdc_tmp.
echo "offline: $offline_exe $offline_params"
$offline_exe $offline_params
ret="$?"

exit $ret
