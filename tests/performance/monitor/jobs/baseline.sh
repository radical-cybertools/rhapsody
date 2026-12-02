#!/bin/bash
# Phase 1 baseline of RHAPSODY's Dragon monitor loop, unchanged code (see ../README.md).
#
# Four measured arms, each in its own Dragon runtime: {rhapsody, raw} x task logs {on, off}.
# Then the optional runs, in this order, each in its own Dragon runtime:
#   - RDA_FENCE=1: the fence benchmarks, on 1 node and on all nodes of the job: Dragon's
#     examples/benchmarks/batch/perf/task_throughput.py (raw Batch) and RHAPSODY's
#     tests/integration/test-hpc/benchmarks/dragon_throughput.py --with-rhapsody. Both time
#     N tasks to batch.fence() (how fast Batch completes tasks), not per-task delivery to the
#     caller, which the measured arms time;
#   - RDA_PROFILE_GIL=1: one interpreter-lock profile per logs-off arm, at its peak rate;
#   - RDA_PROFILE_CPU=1 (the default): one CPU profile per RHAPSODY arm, at its peak rate.
# Then the report.
#
# Submit from the login node, with the site settings file of this work:
#   $RDA_ROOT/jobs/submit.sh cpu <repo>/tests/performance/monitor/jobs/baseline.sh \
#       --nodes=N --ntasks-per-node=1 --exclusive --mem=350G --time=01:30:00 --job-name=j1-baseline-Nn
#
# Argument 1: path of site.env (submit.sh passes it). The harness is found through
# RDA_RHAPSODY_SRC, because sbatch runs a copy of this script from its spool directory.
# Options (environment):
#   RDA_LOAD_ARGS           extra load.py options for the measured arms, e.g. --rates 1000,2000
#   RDA_ARM_DEADLINE        seconds before a measured arm is killed (900)
#   RDA_FENCE, RDA_FENCE_ARGS ("--min_tasks 1024 --max_tasks 16384"), RDA_FENCE_DEADLINE (180)
#   RDA_PROFILE_GIL (0), RDA_PROFILE_CPU (1), RDA_PROFILE_DEADLINE (300)
#   RDA_JOB_BUDGET          seconds from the job's start: an optional run that its deadline would
#                           take past this budget is skipped and logged (0: no budget)
# Results: $RDA_ROOT/runs/j1-<job id>/ (JSON per arm, steps.csv, envelope.{json,md}, fence.{csv,md},
# SVG plots, py-spy summaries, summary.json).
set -u
site=${1:?path of site.env}
# shellcheck source=/dev/null
source "$site"
N=${SLURM_JOB_NUM_NODES:-1}
REPO=$(cd "$RDA_RHAPSODY_SRC/.." && pwd)
HARNESS=$REPO/tests/performance/monitor
OUT=$RDA_ROOT/runs/j1-${SLURM_JOB_ID:-local}
LOAD_ARGS=${RDA_LOAD_ARGS:-}
ARM_DEADLINE=${RDA_ARM_DEADLINE:-900}
FENCE=${RDA_FENCE:-0}
FENCE_ARGS=${RDA_FENCE_ARGS:---min_tasks 1024 --max_tasks 16384}
FENCE_DEADLINE=${RDA_FENCE_DEADLINE:-180}
FENCE_RAW=$RDA_ROOT/build/dragon-src/examples/benchmarks/batch/perf/task_throughput.py
FENCE_RHAPSODY=$REPO/tests/integration/test-hpc/benchmarks/dragon_throughput.py
PROFILE_GIL=${RDA_PROFILE_GIL:-0}
PROFILE_CPU=${RDA_PROFILE_CPU:-1}
PROFILE_DEADLINE=${RDA_PROFILE_DEADLINE:-300}
JOB_BUDGET=${RDA_JOB_BUDGET:-0}
mkdir -p "$OUT"
# shellcheck source=/dev/null
source "$RDA_ROOT/venv/bin/activate"
export PYTHONPATH=$RDA_RHAPSODY_SRC PYTHONNOUSERSITE=1 PYTHONPYCACHEPREFIX=$RDA_ROOT/.pycache
export RDA_RHAPSODY_COMMIT RDA_RHAPSODY_DIRTY RDA_DRAGON_REF
RDA_RHAPSODY_COMMIT=$(git -C "$REPO" rev-parse --short HEAD)
RDA_RHAPSODY_DIRTY=$(git -C "$REPO" status --porcelain --untracked-files=no | wc -l)
ulimit -n "$(ulimit -Hn)"
t_job=$(date +%s)
DRAGON=(dragon -t tcp --network-prefix "$RDA_DRAGON_NET_PREFIX")

log() { echo "=== $(date -Is) $*"; }
cleanup() {
	srun --overlap -N"$N" --ntasks-per-node=1 dragon-cleanup > /dev/null 2>&1 || true
	srun --overlap -N"$N" --ntasks-per-node=1 bash -c \
		"find /dev/shm -maxdepth 1 -user \"\$USER\" -newermt @$t_job -delete 2>/dev/null; true"
}
fits() { # NAME DEADLINE_S -> true if the run fits in RDA_JOB_BUDGET (always, without a budget)
	local used=$(( $(date +%s) - t_job ))
	if [ "$JOB_BUDGET" -gt 0 ] && [ $((used + $2)) -gt "$JOB_BUDGET" ]; then
		log "$1: skipped, its deadline of $2 s would pass the job budget ($used of $JOB_BUDGET s used)"
		status[$1]=skipped
		return 1
	fi
}
run_in_dragon() { # NAME DEADLINE_S NODES SCRIPT options...
	local name=$1 deadline=$2 nodes=$3 script=$4 rc t0=$SECONDS
	shift 4
	mkdir -p "$OUT/$name"
	log "$name: start ($nodes node(s): $(basename "$script") $*)"
	# The working directory is on GPFS: with task logs on, Batch writes runinfo/ there from every node.
	( cd "$OUT/$name" && timeout -k 30 "$deadline" "${DRAGON[@]}" -N "$nodes" python "$script" "$@" ) \
		> "$OUT/$name.log" 2>&1
	rc=$?
	log "$name: dragon exited $rc after $((SECONDS - t0)) s"
	tail -n 12 "$OUT/$name.log"
	cleanup
	status[$name]=$rc
	return $rc
}
run_arm() { # NAME DEADLINE_S load.py options...
	local name=$1 deadline=$2
	shift 2
	run_in_dragon "$name" "$deadline" "$N" "$HARNESS/load.py" "$@"
}
peak_rate() { # JSON -> the target rate of the step where delivery peaked (empty if none)
	python - "$1" <<'EOF'
import json, sys
try:
    steps = [s for s in json.load(open(sys.argv[1])).get("steps", []) if s.get("phase") == "ramp"]
    print(int(max(steps, key=lambda s: s["delivered_rate"])["target_rate"]) if steps else "")
except Exception:
    print("")
EOF
}
profile_arm() { # NAME ARM LOGS [--profile-gil]: a profiling run at the rate where NAME's arm peaked
	local name=$1 arm=$2 logs=$3 rate
	shift 3
	rate=$(peak_rate "$OUT/$arm-logs-$logs.json")
	if [ -z "$rate" ]; then
		log "$name: skipped, no measured ramp"
		status[$name]=skipped
		return
	fi
	fits "$name" "$PROFILE_DEADLINE" || return
	# Kept apart from the measured runs: sampling perturbs them.
	run_arm "$name" "$PROFILE_DEADLINE" --arm "$arm" --task-logs "$logs" --nodes "$N" --rates "$rate" \
		--step-seconds 25 --profile 20 --retain-n 0 "$@" --out "$OUT/$name.json"
}

log "J1 baseline: job ${SLURM_JOB_ID:-local}, $N node(s): ${SLURM_JOB_NODELIST:-$(hostname -s)}; rhapsody $RDA_RHAPSODY_COMMIT (dirty files: $RDA_RHAPSODY_DIRTY); dragon $RDA_DRAGON_REF; budget ${JOB_BUDGET} s"
srun -N"$N" --ntasks-per-node=1 bash -c \
	'echo "node $(hostname -s): $(nproc) CPUs allowed, $(lscpu | sed -n "s/^Model name: *//p"), $(lscpu | sed -n "s/^Thread(s) per core: *//p") thread(s) per core"'

declare -A status
for logs in on off; do
	for arm in rhapsody raw; do
		name=$arm-logs-$logs
		# shellcheck disable=SC2086
		run_arm "$name" "$ARM_DEADLINE" --arm "$arm" --task-logs "$logs" --nodes "$N" --out "$OUT/$name.json" $LOAD_ARGS
	done
done

if [ "$FENCE" = 1 ]; then
	nodes_list=1
	[ "$N" -gt 1 ] && nodes_list="1 $N"
	for nodes in $nodes_list; do
		if [ -f "$FENCE_RAW" ]; then
			# shellcheck disable=SC2086
			fits "fence-raw-${nodes}n" "$FENCE_DEADLINE" \
				&& run_in_dragon "fence-raw-${nodes}n" "$FENCE_DEADLINE" "$nodes" "$FENCE_RAW" $FENCE_ARGS
		else
			log "fence-raw-${nodes}n: skipped, $FENCE_RAW not found"
			status[fence-raw-${nodes}n]=skipped
		fi
		# shellcheck disable=SC2086
		fits "fence-rhapsody-${nodes}n" "$FENCE_DEADLINE" \
			&& run_in_dragon "fence-rhapsody-${nodes}n" "$FENCE_DEADLINE" "$nodes" "$FENCE_RHAPSODY" \
				--with-rhapsody $FENCE_ARGS
	done
fi

# Interpreter-lock profiles: only the thread holding the GIL is sampled, to tell whether a busy
# thread (Dragon's ProcessGroup exception monitor) slows the others.
if [ "$PROFILE_GIL" = 1 ]; then
	for arm in rhapsody raw; do
		profile_arm "$arm-logs-off-gil" "$arm" off --profile-gil
	done
fi

if [ "$PROFILE_CPU" = 1 ]; then
	for logs in on off; do
		profile_arm "rhapsody-logs-$logs-profiled" rhapsody "$logs"
	done
fi

log "report"
python "$HARNESS/report.py" "$OUT" > "$OUT/report.log" 2>&1 || log "report failed: see $OUT/report.log"
cat "$OUT/report.log"

# A skipped optional run does not fail the job; a failed run does.
ok=true
{
	echo "{"
	echo "  \"job\": \"${SLURM_JOB_ID:-local}\", \"nodes\": $N, \"rhapsody\": \"$RDA_RHAPSODY_COMMIT\", \"dragon\": \"$RDA_DRAGON_REF\","
	echo "  \"seconds\": $(( $(date +%s) - t_job )),"
	echo "  \"exit_codes\": {"
	first=1
	for k in "${!status[@]}"; do
		[ $first -eq 1 ] || echo ","
		v=${status[$k]}
		if [ "$v" = skipped ]; then printf '    "%s": "skipped"' "$k"; else printf '    "%s": %s' "$k" "$v"; fi
		first=0
		[ "$v" = skipped ] || [ "$v" -eq 0 ] || ok=false
	done
	echo ""
	echo "  },"
	echo "  \"ok\": $ok"
	echo "}"
} > "$OUT/summary.json"
cat "$OUT/summary.json"
log "J1 done: ok=$ok"
[ "$ok" = true ]
