#!/bin/sh
# Usage: run.sh <language> <folder for the results> <recording>
set -u
echo "transcribing with Whisper tiny" >&2
said=$(whisper-cli -m /tool/ggml-tiny.bin -l "$1" -np -otxt -osrt -of "$2/transcript" -f "$3" 2>&1)
status=$?
# whisper-cli can end well without having read anything.
case $said in *"failed to read"*)
	echo '{"error":"unreadable_audio","message":"the recording cannot be read as WAV, MP3 or Ogg Vorbis"}'
	exit 2
	;;
esac
if [ $status -ne 0 ] || [ ! -f "$2/transcript.txt" ]; then
	printf '%s\n' "$said" | tail -n 5 >&2
	exit 1
fi
echo "{\"words\": $(wc -w <"$2/transcript.txt")}"
