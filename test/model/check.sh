#!/bin/sh
# Checks the models with TLC (MIT), and that each breaks when a safeguard is
# taken out. Usage: check.sh [folder to work in]
set -eu
here=$(cd "$(dirname "$0")" && pwd)
work=${1:-$(mktemp -d)}
jar="$work/tla2tools.jar"
[ -f "$jar" ] || curl -sSfL -o "$jar" https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar
echo "936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88  $jar" | shasum -a 256 -c - >/dev/null
cp "$here"/*.tla "$work/"
cd "$work"

# run NAME MODULE EXPECTED CONSTANTS...: EXPECTED is "holds" or what TLC must say.
run() {
	name=$1 module=$2 expected=$3
	shift 3
	{
		echo "SPECIFICATION Spec"
		echo "CONSTANTS"
		for c in "$@"; do echo "  $c"; done
		if [ "$module" = Jobs ]; then
			echo "INVARIANTS Fenced EndedOnce ResultIsOwners AttemptsBounded LimitKept TurnsTaken"
			# The wider run checks the invariants only: the property costs far more.
			if [ "$name" != jobs-wider ]; then echo "PROPERTIES EveryJobEnds"; fi
		else
			echo "INVARIANTS DecidedOnce RunsOnlyIfApproved NotAfterTheDeadline"
			echo "PROPERTIES NeverWaitsForever"
		fi
	} >"$name.cfg"
	java -XX:+UseParallelGC -Djava.io.tmpdir="$work" -cp "$jar" tlc2.TLC -workers auto -lncheck final -metadir "$work/states-$name" -config "$name.cfg" "$module" >"$name.log" 2>&1 || true
	if [ "$expected" = holds ]; then
		expected="No error has been found"
	fi
	if grep -q "$expected" "$name.log"; then
		echo "$name: $expected ($(grep 'distinct states found' "$name.log" | tail -1))"
	else
		echo "$name: wanted: $expected"
		tail -60 "$name.log"
		exit 1
	fi
}

jobs() { # NJobs OfFirst NWorkers MaxAttempts Limit MaxLapses MaxReleases Fencing TakeTurns RenewChecks
	echo "NJobs=$1 OfFirst=$2 NWorkers=$3 MaxAttempts=$4 Limit=$5 MaxLapses=$6 MaxReleases=$7 Fencing=$8 TakeTurns=$9 RenewChecks=${10}"
}
# shellcheck disable=SC2046 # one constant each
{
	run jobs Jobs holds $(jobs 3 2 2 3 1 2 1 TRUE TRUE TRUE)
	run jobs-wider Jobs holds $(jobs 4 2 2 2 2 1 0 TRUE TRUE TRUE)
	run without-fencing Jobs "Invariant Fenced is violated" $(jobs 3 2 2 3 2 1 0 FALSE TRUE TRUE)
	run without-turns Jobs "Invariant TurnsTaken is violated" $(jobs 4 3 2 2 2 0 0 TRUE FALSE TRUE)
	run renewing-regardless Jobs "Invariant LimitKept is violated" $(jobs 3 2 2 3 1 1 0 TRUE TRUE FALSE)
}
run approval Approval holds 'Replicas={r1,r2,r3}' OnlyWaiting=TRUE InTime=TRUE
run decided-twice Approval "Invariant DecidedOnce is violated" 'Replicas={r1,r2}' OnlyWaiting=FALSE InTime=TRUE
run decided-late Approval "Invariant NotAfterTheDeadline is violated" 'Replicas={r1,r2}' OnlyWaiting=TRUE InTime=FALSE
