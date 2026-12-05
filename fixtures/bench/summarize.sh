#!/bin/sh
set -eu

SCRIPT_DIR="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
RESULTS_CSV="${1:-${BENCH_RESULTS_CSV:-$SCRIPT_DIR/results.csv}}"

if [ ! -f "$RESULTS_CSV" ]; then
    echo "results CSV not found: $RESULTS_CSV" >&2
    exit 1
fi

awk -F',' '
NR == 1 && $1 == "arm" { next }
NF < 8 { next }
{
    arm = $1
    success = ($4 == "true" || $4 == "1") ? 1 : 0
    tot = $7
    wall = $8 + 0

    if (!(arm in seen)) {
        order[++n_arms] = arm
        seen[arm] = 1
    }
    runs[arm]++
    succ[arm] += success
    wall_sum[arm] += wall
    if (tot == "unknown" || tot == "") {
        unknown_rows[arm]++
    } else {
        known_tot[arm] += (tot + 0)
    }
}
END {
    printf "%-16s %5s %8s %16s %20s %10s\n", "ARM", "RUNS", "SUCCESS", "TOTAL_TOKENS", "TOKENS_PER_SUCCESS", "AVG_WALL_S"
    for (i = 1; i <= n_arms; i++) {
        arm = order[i]
        r = runs[arm]
        s = succ[arm] + 0
        u = unknown_rows[arm] + 0
        kt = known_tot[arm] + 0
        if (u > 0 && kt == 0) {
            tot_disp = "unknown"
            tps_disp = "unknown"
        } else if (u > 0) {
            tot_disp = sprintf("%d (+%d unk)", kt, u)
            tps_disp = "unknown"
        } else {
            tot_disp = sprintf("%d", kt)
            if (s > 0) {
                tps_disp = sprintf("%.1f", kt / s)
            } else {
                tps_disp = "n/a (0 successes)"
            }
        }
        avg_wall = (r > 0) ? (wall_sum[arm] / r) : 0
        printf "%-16s %5d %4d/%-3d %16s %20s %10.2f\n", arm, r, s, r, tot_disp, tps_disp, avg_wall
    }
}
' "$RESULTS_CSV"
