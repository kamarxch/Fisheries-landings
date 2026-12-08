
BEGIN {
    FS = "\t"
}

{
    key = $1
    value = $2

    totals[key] += value
}

END {
    printf "record_count\t%.0f\n", totals["record_count"]
    printf "total_catch_t\t%.6f\n", totals["total_catch_t"] / 1000000
    printf "total_value_eur\t%.2f\n", totals["total_value_eur"] / 100
}
