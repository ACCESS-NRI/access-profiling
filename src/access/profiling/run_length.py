# Copyright 2025 ACCESS-NRI and contributors. See the top-level COPYRIGHT file for details.
# SPDX-License-Identifier: Apache-2.0

"""How many model years one run of a climate model simulates.

A climate model simulates the same length of model time at every run, or at every cycle of a suite, and its
configuration states that length in its own words: Payu's `calendar: runtime:`, a namelist, or a variable of a Rose
suite. The configurations of the ACCESS models read those words, and `run_length_years` turns them into model years,
exactly or not at all. The workflow engines that run them keep the result in the attributes of each parsed experiment,
`ParsedExperiment.attrs`, under the key `MODEL_YEARS`. `access.profiling.model_years` and `access.profiling.nci` read
it from there.

A model year is a dimension of its own here. pint's `year` is a Julian year of 365.25 days, so a model year counted
in it would convert to days, or cancel against a day, in whatever calendar the model ran. This module therefore
defines `model_year` in pint's application registry, which `pint.Unit` reads, and makes the unit `model_year` of it.

The registry refuses to define a unit twice, so this module defines `model_year` only where the registry lacks it. It
can then be imported again, as IPython's autoreload does with a module whose file changed. A `model_year` that
something else defined first is refused, unless it is of the same dimension. The unit is made once, at import, as the
units of the metrics are. The cost and the model years per day are then computed in the registry that the parsed data
is in, even after a notebook makes another registry pint's application registry.
"""

from pint import Unit, get_application_registry


def _define_base_unit(name: str, dimension: str) -> None:
    """Defines a unit of a dimension of its own in pint's application registry, unless the registry has it already.

    Args:
        name (str): The name of the unit, which is also its symbol.
        dimension (str): The name of its dimension, without the brackets pint writes around it.

    Raises:
        ValueError: If the registry has a unit of that name already, of another dimension.
    """
    registry = get_application_registry()
    if name not in registry:
        registry.define(f"{name} = [{dimension}]")
    elif (defined := registry.get_dimensionality(name)) != {f"[{dimension}]": 1}:
        raise ValueError(
            f"pint's application registry defines the unit {name!r} already, as a unit of {defined}, but "
            f"access-profiling needs {name!r} to be a dimension of its own, [{dimension}]. Make a registry without "
            "it pint's application registry before importing access-profiling."
        )


# A year of the model's calendar: the module docstring says why it is a dimension of its own.
_define_base_unit("model_year", "model_time")

model_year: Unit = Unit("model_year")
"""A year of the model's calendar, as a pint unit of a dimension of its own, which converts to no time."""

MODEL_YEARS: str = "model_years"
"""The key of the attributes of a parsed experiment that holds the model years one run of it simulates."""


def run_length_years(
    years: int = 0, months: int = 0, seconds: float = 0, *, days_per_year: int | None, source: str
) -> float:
    """Returns how many model years a run of the given length simulates, exactly.

    Years and months are counted as model years, twelve months to the year, whatever the calendar. A length in days,
    or in shorter units, is counted in the years of the model's calendar, which is exact only where every year has the
    same length: 365 days in a calendar without leap years, 360 in a 360-day one. In a calendar with leap years, how
    many years a number of days makes depends on the dates, which the configuration of a run does not state, so such a
    length is refused rather than approximated.

    Args:
        years (int): Whole years of the run length.
        months (int): Whole months of the run length.
        seconds (float): The rest of the run length, in seconds: days are 86400 seconds each.
        days_per_year (int | None): The days in every year of the model's calendar, or None where its years differ in
            length, as in a calendar with leap years, or where the calendar is not stated.
        source (str): What states the run length, such as the path of a file, for a message.

    Returns:
        float: The model years.

    Raises:
        ValueError: If the length has seconds and the calendar's years differ in length, or if it is not positive.
    """
    if seconds and days_per_year is None:
        raise ValueError(
            f"{source} states a run length of {seconds} seconds besides any years and months. How many model years "
            "that is depends on the dates, since the model's calendar has years of different lengths or is not "
            "stated, so state the run length in whole months or years."
        )
    total = years + months / 12 + (seconds / (86400 * days_per_year) if seconds else 0)
    if total <= 0:
        raise ValueError(f"{source} states a run of {total} model years, which simulates no time.")
    return total
