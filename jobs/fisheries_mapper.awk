
BEGIN {
    FS = ","
}

NF == 2 {
    catch = $1
    value = $2

    # Convert decimal values into integer units.
    catch_units = catch * 1000000
    value_units = value * 100

    printf "record_count\t1\n"
    printf "total_catch_t\t%.0f\n", catch_units
    printf "total_value_eur\t%.0f\n", value_units
}
