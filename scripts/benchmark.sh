#!/usr/bin/env bash
# Measures how fast the pipeline is, and which part takes the most time.
#
# Usage: scripts/benchmark.sh <build folder> <recording> [number of runs]
# Needs a Release build, and Kafka: docker compose up -d --wait
# Close other programs first, because they make the results slower and less equal.
#
#   Test 1: the topic is already full, and only the processor is timed.
#   Test 2: the replayer and the processor run together, timed from the first message sent.
# Both end when the last batch is saved (and its position is committed, which takes a moment).
#
# Every run has its own topic, group and folder. Every result is shown, also the slow ones.

set -euo pipefail

if [[ $# -lt 2 ]]; then
    echo "Usage: benchmark.sh <build folder> <recording> [number of runs]"
    exit 2
fi
build=$(realpath "$1")
recording=$(realpath "$2")
runs=${3:-5}
cd "$(dirname "$0")/.."

if ! grep -q '^CMAKE_BUILD_TYPE:.*=Release$' "$build/CMakeCache.txt"; then
    echo "$build isn't a Release build, so its speeds mean nothing. Make one with:"
    echo "  cmake -S . -B <build folder> -DCMAKE_BUILD_TYPE=Release && cmake --build <build folder>"
    exit 1
fi
cmake --build "$build" --target processor replayer > /dev/null  # Measure the newest code.

work=$(mktemp -d -t mdi_benchmark_XXXXXX)
prefix="tmp-benchmark-$(date +%s)-$$"
topic=""      # The topic of this run, while it exists.
processor=""  # The process ID, while it's running.

kafka() { docker compose exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka "/opt/kafka/bin/$1" \
              --bootstrap-server 127.0.0.1:9092 "${@:2}"; }

remove_topic() {
    [[ -z $topic ]] && return
    kafka kafka-topics.sh --delete --topic "$topic" > /dev/null 2>&1 ||
        echo "Couldn't delete the temporary topic $topic"
    kafka kafka-consumer-groups.sh --delete --group "$topic" > /dev/null 2>&1 || true
    topic=""
}
clean_up() {
    # || true: it may have stopped already, and we must still clean up the rest.
    if [[ -n $processor ]]; then kill "$processor" 2> /dev/null || true; fi
    remove_topic
    rm -r "$work"
}
trap clean_up EXIT

fail() {
    echo "FAILED: $1"
    tail -n 20 "$work"/*.log 2> /dev/null || true
    exit 1
}

# Prints the number after "<name>: " in a file.
value() { sed -n "s/^$1: //p" "$2"; }
# Reads numbers, one per line, and prints the one in the middle.
median() { sort -g | awk '{ v[NR] = $1 } END { m = int((NR + 1) / 2)
                            print NR % 2 ? v[m] : (v[m] + v[m + 1]) / 2 }'; }

# Prints one line of results, and remembers it for the median. Uses $messages, $updates and $mb.
report() {  # <test> <run> <seconds>
    local speeds
    speeds=$(awk -v s="$3" -v m="$messages" -v u="$updates" -v b="$mb" \
                 'BEGIN { print s, m / s, u / s, b / s }')
    echo "$speeds" >> "$work/$1.speeds"
    # shellcheck disable=SC2086  # We want the four numbers as four arguments.
    printf "  run %-3s %8.3f s %12.0f %18.0f %10.1f\n" "$2" $speeds
}
header() { printf "%s\n  %-7s %10s %12s %18s %10s\n" "$1" "" "time" "messages/s" \
               "price updates/s" "MB/s"; }
print_median() {  # <test>
    printf "  %-7s %8.3f s %12.0f %18.0f %10.1f\n" median \
        "$(cut -d' ' -f1 "$work/$1.speeds" | median)" \
        "$(cut -d' ' -f2 "$work/$1.speeds" | median)" \
        "$(cut -d' ' -f3 "$work/$1.speeds" | median)" \
        "$(cut -d' ' -f4 "$work/$1.speeds" | median)"
}

# Where the processor's time went, for the report at the end.
parts=("reading Kafka" "parsing" "cleaning and collecting" "saving")
remember_parts() {  # <test>
    local part
    for part in "${parts[@]}"; do value "$part" "$work/out" >> "$work/$1.$part"; done
}
print_parts() {  # <test>
    local part
    for part in "${parts[@]}"; do median < "$work/$1.$part" | sed "s/^/$part;/"; done |
        awk -F';' '{ n[NR] = $1; t[NR] = $2; sum += $2 }
                   END { for (i = 1; i <= NR; ++i)
                             printf "  %-24s %7.3f s  %5.1f%%\n", n[i], t[i], 100 * t[i] / sum }'
}

check_processor() {  # It must have saved everything, once.
    [[ $(value messages "$work/out") == "$messages" ]] || fail "the processor missed messages"
    [[ $(value "price updates" "$work/out") == "$updates" ]] || fail "wrong number of updates"
}

echo "CPU:            $(sed -n 's/^model name[^:]*: //p' /proc/cpuinfo | head -n 1)"
echo "CPU threads:    $(nproc)"
echo "Memory:         $(awk '/MemTotal/ { printf "%.1f GB", $2 / 1e6 }' /proc/meminfo)"
echo "Busy programs:  $(cut -d' ' -f1 /proc/loadavg) (load average, should be near 0)"
echo "Recording:      $(basename "$recording"), $(stat -c %s "$recording" | awk '{ printf "%.1f MB", $1 / 1e6 }')"
echo

# ---------- Test 1 ----------
for ((run = 1; run <= runs; ++run)); do
    topic="$prefix-1-$run"
    "$build/replayer" "$recording" --topic "$topic" > "$work/sent" 2> "$work/replayer.log" ||
        fail "the replayer"
    if ((run == 1)); then
        messages=$(value delivered "$work/sent")
        updates=$(value "price updates" "$work/sent")
        mb=$(value "MB of JSON" "$work/sent")
        echo "Messages:       $messages, with $updates price updates and $mb MB of JSON"
        echo
        header "Test 1: only the processor, from a full topic"
    fi
    "$build/processor" --topic "$topic" --group "$topic" --output "$work/output" \
        --stop-after "$messages" > "$work/out" 2> "$work/processor.log" || fail "the processor"
    check_processor
    report 1 "$run" "$(value seconds "$work/out")"
    remember_parts 1
    rm -r "$work/output"
    remove_topic
done
print_median 1
echo

# ---------- Test 2 ----------
header "Test 2: the replayer and the processor together"
for ((run = 1; run <= runs; ++run)); do
    topic="$prefix-2-$run"
    kafka kafka-topics.sh --create --topic "$topic" --partitions 1 --replication-factor 1 \
        > /dev/null 2> "$work/topic.log" || fail "creating the topic"
    "$build/processor" --topic "$topic" --group "$topic" --output "$work/output" \
        --stop-after "$messages" > "$work/out" 2> "$work/processor.log" &
    processor=$!
    # Start sending when the processor is ready, so its start doesn't count.
    until grep -q "Press Ctrl+C" "$work/processor.log"; do
        kill -0 "$processor" 2> /dev/null || fail "the processor didn't start"
        sleep 0.05
    done
    "$build/replayer" "$recording" --topic "$topic" > "$work/sent" 2> "$work/replayer.log" ||
        fail "the replayer"
    wait "$processor" || fail "the processor"
    processor=""
    check_processor
    # Both programs read the same steady clock, so we can subtract.
    report 2 "$run" "$(awk -v a="$(value "started at (steady clock)" "$work/sent")" \
                           -v b="$(value "saved at (steady clock)" "$work/out")" \
                           'BEGIN { print b - a }')"
    value seconds "$work/sent" >> "$work/replayer.seconds"
    rm -r "$work/output"
    remove_topic
done
print_median 2
echo "  (the replayer alone was done after $(median < "$work/replayer.seconds") s)"
echo

echo "Where the processor's time goes in test 1 (median of each part)"
print_parts 1
