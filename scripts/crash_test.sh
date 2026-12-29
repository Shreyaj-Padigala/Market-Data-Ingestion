#!/usr/bin/env bash
# Kills the processor with "kill -9" at random moments, starts it again each time, and checks
# that the result is exactly the same as without any crash.
#
# Usage: scripts/crash_test.sh <build folder> <recording> [number of kills] [messages per save]
# Needs Kafka: docker compose up -d --wait
#
# It uses its own topic, group and folder, and removes them at the end. If something goes
# wrong, it keeps the folder, so you can look at what happened.

set -euo pipefail

if [[ $# -lt 2 ]]; then
    echo "Usage: crash_test.sh <build folder> <recording> [number of kills] [messages per save]"
    exit 2
fi
build=$(realpath "$1")
recording=$(realpath "$2")
kills=${3:-10}
cd "$(dirname "$0")/.."

name="tmp-crash-$(date +%s)-$$"  # For the topic and the group.
work=$(mktemp -d -t mdi_crash_XXXXXX)
output="$work/crashed"
processor=""  # The process ID, while it's running.
passed=false

kafka() { docker compose exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka "/opt/kafka/bin/$1" \
              --bootstrap-server 127.0.0.1:9092 "${@:2}"; }

clean_up() {
    # || true: it may have stopped already, and we must still clean up the rest.
    if [[ -n $processor ]]; then kill -9 "$processor" 2> /dev/null || true; fi
    kafka kafka-topics.sh --delete --topic "$name" > /dev/null 2>&1 ||
        echo "Couldn't delete the temporary topic $name"
    kafka kafka-consumer-groups.sh --delete --group "$name" > /dev/null 2>&1 || true
    if $passed; then rm -r "$work"; else echo "The files are still in $work"; fi
}
trap clean_up EXIT

fail() {
    echo "FAILED: $1"
    tail -n 20 "$work/processor.log" 2> /dev/null || true
    exit 1
}

# The number of messages that are saved. The newest manifest's name ends with the last offset.
saved() {
    local newest
    newest=$(ls "$output/_manifests" 2> /dev/null | grep '\.json$' | tail -n 1) || true
    if [[ -z $newest ]]; then echo 0; return; fi
    newest=${newest%.json}
    echo $((10#${newest#*-} + 1))  # 10# because the zeros in front would mean octal.
}

random_below() { echo $(((RANDOM * 32768 + RANDOM) % $1)); }

echo "Converting the recording without Kafka, to compare with..."
"$build/recording_to_parquet" "$work/expected" "$recording" > "$work/expected.log"
expected="$work/expected/$(basename "$recording" .txt)"

echo "Replaying the recording..."
"$build/replayer" "$recording" --topic "$name" > "$work/replayer.log"
total=$(sed -n 's/^delivered: //p' "$work/replayer.log")

# Small batches, so that the processor is saving most of the time and we often hit that.
batch=${4:-$((total / 200 + 1))}
run=("$build/processor" --topic "$name" --group "$name" --output "$output"
     --save-messages "$batch")
echo "$total messages, saved $batch at a time. Killing the processor $kills times..."

killed=0
while_saving=0
while ((killed < kills)); do
    before=$(saved)
    "${run[@]}" > /dev/null 2>> "$work/processor.log" &
    processor=$!

    # Choose a random moment. Sometimes that's right after the start, to hit the replay too.
    # Otherwise, let it save a random number of messages first. The limit makes sure that
    # there's always work left for the other kills.
    if ((killed % 4 != 3)); then
        goal=$((before + 1 + $(random_below $((2 * (total - before) / (kills - killed + 2))))))
        for ((tries = 0; $(saved) < goal; ++tries)); do
            kill -0 "$processor" 2> /dev/null || fail "the processor stopped by itself"
            ((tries < 6000)) || fail "the processor doesn't make progress"
            sleep 0.005
        done
    fi
    sleep "0.$(printf %03d "$(random_below 150)")"

    kill -9 "$processor" 2> /dev/null || fail "kill $((killed + 1)) missed: it wasn't running"
    status=0
    wait "$processor" 2> /dev/null || status=$?
    processor=""
    ((status == 137)) || fail "kill $((killed + 1)) missed: it had stopped with code $status"
    now=$(saved)
    ((now < total)) || fail "kill $((killed + 1)) came after all the work. Use smaller batches"

    killed=$((killed + 1))
    # A .pending file without its manifest means that a batch was being saved.
    moment="between saves"
    for pending in "$output"/_manifests/*.pending; do
        if [[ -e $pending && ! -e ${pending%.pending}.json ]]; then
            moment="WHILE SAVING"
            while_saving=$((while_saving + 1))
        fi
    done
    echo "  kill $killed: $moment, after $now messages were saved"
done
((while_saving > 0)) || fail "no kill came while a batch was being saved. Use smaller batches"

echo "Letting it finish..."
"${run[@]}" --stop-at-end > "$work/last.log" 2>> "$work/processor.log" ||
    fail "the last run stopped with an error"
"$build/compare_parquet" "$expected" "$output" || fail "the tables are different"
passed=true
echo "PASSED: $killed kills, $while_saving of them while saving. Nothing is missing, repeated or changed."
