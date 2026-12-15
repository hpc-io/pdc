#!/bin/bash
# Checkpoint/restart round-trip for pdc_export:
#   seed -> close (checkpoint) -> restart -> pdc_export -> close -> verify HDF5
#
# Usage:
#   ./run_checkpoint_export_test.sh \
#       "<seed_exe> [args...]" \
#       "<export_exe> [args...]" \
#       "<verify_exe> [args...]"

run_cmd=""

if [[ "$SUPERCOMPUTER" == "perlmutter" ]]; then
    run_cmd="srun -n 1 --mem=25600 --cpu_bind=cores --overlap"
fi

if [ $# -lt 3 ]; then
    echo "Usage: $0 \"<seed_exe> [args...]\" \"<export_exe> [args...]\" \"<verify_exe> [args...]\""
    exit -1
fi

seed_args="$1"
export_args="$2"
verify_args="$3"

read -ra seed_parts <<< "$seed_args"
seed_exe="${seed_parts[0]}"
seed_params="${seed_parts[@]:1}"

read -ra export_parts <<< "$export_args"
export_exe="${export_parts[0]}"
export_params="${export_parts[@]:1}"

read -ra verify_parts <<< "$verify_args"
verify_exe="${verify_parts[0]}"
verify_params="${verify_parts[@]:1}"

for exe in "$seed_exe" "$export_exe" "$verify_exe"; do
    if [ ! -x "$exe" ]; then
        echo "missing executable: $exe" && exit -2
    fi
done

rm -rf pdc_data pdc_tmp
rm -f [0-9]*.hdf5

echo "$run_cmd ./pdc_server &"
$run_cmd "./pdc_server" &
sleep 1

echo "seeding: $seed_exe $seed_params"
$run_cmd $seed_exe $seed_params
ret="$?"
if [ "$ret" -ne 0 ]; then
    $run_cmd "./close_server"
    exit "$ret"
fi

echo "$run_cmd ./close_server"
$run_cmd "./close_server"

echo "$run_cmd ./pdc_server restart &"
$run_cmd "./pdc_server" restart &
sleep 1

echo "exporting: $export_exe $export_params"
$run_cmd $export_exe $export_params
ret="$?"
if [ "$ret" -ne 0 ]; then
    $run_cmd "./close_server"
    exit "$ret"
fi

echo "$run_cmd ./close_server"
$run_cmd "./close_server"

echo "verifying: $verify_exe $verify_params"
$verify_exe $verify_params
ret="$?"

exit $ret
