#!/bin/sh
# Takes the figures for the README: the marketplace profile on a large
# dataset, without faults and with them.
#
#   scripts/measure.sh load       load the dataset once into a template database
#   scripts/measure.sh nofaults   RUNS runs without faults
#   scripts/measure.sh faults     RUNS runs with every fault on
#   scripts/measure.sh trigger-cost   RUNS rounds without faults, each with
#                                 the schema as it is and with the commit-time
#                                 balance check removed, taken in turns
#                                 (docs/FINDINGS.md, section 17)
#
# Two rules make the runs comparable (docs/FINDINGS.md, sections 9 and 12):
#
#   - Every run starts from a copy of the same loaded database, made with
#     CREATE DATABASE ... TEMPLATE. The loader uses random numbers, so loading
#     again would give each run different data; a copy is identical.
#   - Every run is bracketed by a short fixed benchmark. If the benchmark
#     before and the one after differ by more than TOLERANCE percent, the
#     machine was not in the same state throughout: the run is discarded and
#     repeated, up to MAX_ATTEMPTS times. The benchmark itself varies by a few
#     percent on a machine that is in use, so when a run is discarded twice in
#     a row the limit is widened to RELAXED_TOLERANCE for the rest of the
#     session. The summary says under which limit each run was accepted.
#
# Needs `make db` and `make build`. Results go to OUT; summary.tsv has one
# line per attempt.
set -eu

PG_URL=${PG_URL:-postgres://postgres:postgres@localhost:5432}
DB_CONTAINER=${DB_CONTAINER:-ledger-db}
CUSTOMERS=${CUSTOMERS:-1000000}
MERCHANTS=${MERCHANTS:-1000}
HISTORY=${HISTORY:-10000000}
FEE_ACCOUNTS=${FEE_ACCOUNTS:-1}
RUNS=${RUNS:-3}
NOFAULT_WRITES=${NOFAULT_WRITES:-200000}
FAULT_WRITES=${FAULT_WRITES:-500000}
TOLERANCE=${TOLERANCE:-5}
RELAXED_TOLERANCE=${RELAXED_TOLERANCE:-8}
MAX_ATTEMPTS=${MAX_ATTEMPTS:-5}
OUT=${OUT:-results/final}

SEED_DB=ledger_seed     # the loaded dataset; never written to after loading
RUN_DB=ledger_chaos     # a copy of it, made again for every run
CALIB_DB=ledger_calib   # the calibration benchmark's own empty database
DATASET=big

sql() {
	docker exec "$DB_CONTAINER" psql -q -At -v ON_ERROR_STOP=1 -U postgres -d postgres "$@"
}

url() {
	echo "$PG_URL/$1?sslmode=disable"
}

load() {
	if [ "$(sql -c "SELECT count(*) FROM pg_database WHERE datname = '$SEED_DB'")" = 1 ]; then
		echo "$SEED_DB exists already; drop it by hand to load again" >&2
		exit 1
	fi
	sql -c "CREATE DATABASE $SEED_DB"
	bin/chaos -database-url "$(url $SEED_DB)" -out "$OUT" -load-only \
		-profile marketplace -dataset $DATASET -fee-accounts "$FEE_ACCOUNTS" \
		-customers "$CUSTOMERS" -merchants "$MERCHANTS" -history "$HISTORY"
	# So that every copy starts without pending cleanup work. PARALLEL 0
	# because a parallel vacuum asks for more shared memory than the 64 MB
	# a Docker container has by default, and fails.
	docker exec "$DB_CONTAINER" psql -q -v ON_ERROR_STOP=1 -U postgres -d $SEED_DB \
		-c 'VACUUM (FREEZE, ANALYZE, PARALLEL 0)' -c 'CHECKPOINT'
	sql -c "SELECT 'loaded: ' || pg_size_pretty(pg_database_size('$SEED_DB'))"
}

# calibrate prints the throughput of the fixed benchmark: uniform profile,
# 2,000 accounts, no hot pair, 64 connections, 200,000 transfers, no faults.
calibrate() {
	sql -c "DROP DATABASE IF EXISTS $CALIB_DB WITH (FORCE)" -c "CREATE DATABASE $CALIB_DB"
	bin/chaos -database-url "$(url $CALIB_DB)" -out "$OUT/calibration" -no-faults \
		-accounts 2000 -hot-fraction 0 -server-db-conns 64 -transfers 200000 |
		sed -n 's/.*(\([0-9]*\) operations\/s.*/\1/p'
}

# measure LABEL FLAGS... runs the harness on a fresh copy of the dataset
# until a run is bracketed by two calibrations that agree.
measure() {
	label=$1
	shift
	attempt=1
	discarded=0
	while :; do
		sql -c "DROP DATABASE IF EXISTS $RUN_DB WITH (FORCE)" \
			-c "CREATE DATABASE $RUN_DB TEMPLATE $SEED_DB STRATEGY FILE_COPY"
		log="$OUT/$label-attempt$attempt.log"
		# An experiment changes the copy, never the template or the schema
		# in the repository. What the statements print is kept so that the
		# state the run started from can be checked afterwards.
		if [ -n "$copy_sql" ]; then
			docker exec "$DB_CONTAINER" psql -q -At -v ON_ERROR_STOP=1 -U postgres -d $RUN_DB \
				-c "$copy_sql" >"$OUT/$label-attempt$attempt.copy-sql.log"
		fi

		before=$(calibrate)
		status=0
		bin/chaos -database-url "$(url $RUN_DB)" -out "$OUT" \
			-profile marketplace -dataset $DATASET -fee-accounts "$FEE_ACCOUNTS" \
			-customers "$CUSTOMERS" -merchants "$MERCHANTS" -history "$HISTORY" "$@" >"$log" 2>&1 || status=$?
		after=$(calibrate)

		limit=$TOLERANCE
		if [ -f "$OUT/relaxed" ]; then
			limit=$RELAXED_TOLERANCE
		fi
		drift=$(awk -v a="$before" -v b="$after" 'BEGIN { d = (b - a) / a * 100; if (d < 0) d = -d; printf "%.1f", d }')
		valid=$(awk -v d="$drift" -v t="$limit" 'BEGIN { print (d <= t) ? "valid" : "discarded" }')
		verdict=$(sed -n 's/.*chaos run [0-9a-f]*: \([A-Z]*\) .*/\1/p' "$log")
		rate=$(sed -n 's/^  elapsed .* \([0-9]*\) committed\/s).*/\1/p' "$log")
		printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
			"$label" "$attempt" "$valid" "$limit" "$before" "$after" "$drift" "${verdict:-ERROR}" "${rate:-0}" "$log" |
			tee -a "$OUT/summary.tsv"

		# A failed verification is a result, not a reason to try again.
		if [ "$status" = 1 ] || [ "$status" = 2 ]; then
			echo "$label: the harness exited with status $status, see $log" >&2
			exit 1
		fi
		if [ "$valid" = valid ] && [ "$status" = 0 ]; then
			return 0
		fi
		if [ "$valid" = discarded ]; then
			discarded=$((discarded + 1))
			if [ "$discarded" -ge 2 ] && [ ! -f "$OUT/relaxed" ]; then
				echo "$label: discarded twice in a row at $TOLERANCE%; the limit is $RELAXED_TOLERANCE% from here on" >&2
				: >"$OUT/relaxed"
			fi
		fi
		if [ "$attempt" -ge "$MAX_ATTEMPTS" ]; then
			echo "$label: no valid run in $MAX_ATTEMPTS attempts" >&2
			exit 1
		fi
		attempt=$((attempt + 1))
	done
}

# SQL run on each fresh copy before the run that uses it; empty for the
# README figures.
copy_sql=
list_triggers="SELECT 'triggers on the copy: ' || coalesce(string_agg(tgname, ', ' ORDER BY tgname), 'none') FROM pg_trigger WHERE NOT tgisinternal"
drop_balance_check="DROP TRIGGER transactions_balanced ON transactions; DROP TRIGGER entries_balanced ON entries; $list_triggers"

# balance_check_run ROUND VARIANT
balance_check_run() {
	case $2 in
	with) copy_sql=$list_triggers ;;
	without) copy_sql=$drop_balance_check ;;
	esac
	measure "$2-balance-check-$1" -transfers "$NOFAULT_WRITES" -no-faults
	copy_sql=
}

mkdir -p "$OUT/calibration"
[ -f "$OUT/summary.tsv" ] ||
	printf 'run\tattempt\tcalibration\tlimit_pct\tcalib_before\tcalib_after\tdrift_pct\tverdict\tcommitted_per_s\tlog\n' >"$OUT/summary.tsv"

case ${1:-} in
load)
	load
	;;
nofaults)
	for i in $(seq 1 "$RUNS"); do
		measure "nofaults-$i" -transfers "$NOFAULT_WRITES" -no-faults
	done
	;;
faults)
	for i in $(seq 1 "$RUNS"); do
		measure "faults-$i" -transfers "$FAULT_WRITES"
	done
	;;
trigger-cost)
	# The order alternates so that a machine that gets steadily faster or
	# slower does not favour one variant.
	for i in $(seq 1 "$RUNS"); do
		if [ $((i % 2)) = 1 ]; then
			balance_check_run "$i" with
			balance_check_run "$i" without
		else
			balance_check_run "$i" without
			balance_check_run "$i" with
		fi
	done
	;;
*)
	echo "usage: $0 load|nofaults|faults|trigger-cost" >&2
	exit 2
	;;
esac
