#!/bin/sh
# {{.Name}}. Usage: run.sh <shout> <folder for the results> <text file>
# A JSON object as the output is the job's result. Exit with a status that
# tool.yaml lists as final when the job itself is at fault.
set -eu
lines=$(wc -l <"$3" | tr -d ' ')
words=$(wc -w <"$3" | tr -d ' ')
report="$lines lines, $words words"
if [ "$1" = true ]; then report=$(echo "$report" | tr '[:lower:]' '[:upper:]'); fi
echo "$report" >"$2/report.txt"
echo "{\"lines\": $lines, \"words\": $words}"
