from collections.abc import Mapping


def formatter(
    to_format: str,
    mapping: Mapping[str, str],
    recursion_limit: int | None = 5,
    recursion_count: int = 0,
) -> str:
    """Recursive formatter

    Applies `format_map()` to the `to_format` string recursively until
    the string stops changing or the recursion limit is reached. Allows
    nested formatting variables, e.g.:

    ```
    d = PreserveFormatDict(
        module_cmd="module load firedrake/{firedrake_version}",
        firedrake_version="2025.10.3"
    )
    script="{module_cmd}\nmpirun python3 base_case.py"
    script_formatted = format(script, d)
    print(script_formatted)
     module load firedrake/2025.10.3\n mpirun python3 base_case.py
    ```

    Args:
        to_format: Input string to apply `format_map` to
        mapping: The mapping to apply.
        recursion_limit: The maximum stack depth for this function. Set to
                         `None` allow unlimited recursion. WARNING: this can
                         lead to a `RecursionError` when e.g.
                         `mapping = { 'b': '{a}', 'a', '{b}' }`
                         Defaults to 5.
        recursion_count: The current stack depth of the function


    Returns:
        The result of `format_map()` applied to `to_format` `recursion_limit` times
    """
    formatted = to_format.format_map(mapping)
    if formatted == to_format or (
        recursion_limit is not None and recursion_count >= recursion_limit
    ):
        return formatted
    return formatter(formatted, mapping, recursion_limit, recursion_count + 1)
