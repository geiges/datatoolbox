#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Created on Fri Nov 12 09:14:25 2021

@author: ageiges
"""

# import pyam
import pandas as pd
import tqdm
import xarray as xr

from datatoolbox.data_structures import _pack_dimensions
from datatoolbox import data_structures, util


def _filter(data, level=None, regex=False, **filters):
    # filter by columns and list of values
    keep = True

    for field, pattern in filters.items():
        # treat `col=None` as no filter applied
        if pattern is None:
            continue

        if field not in data:
            raise ValueError(f"filter by `{field}` not supported")

        keep &= util.pattern_match(data[field], pattern, regex=regex)

    if level is not None:
        keep &= data["variable"].str.count(r"\|") == level

    table = pd.DataFrame(data if keep is True else data.loc[keep])
    return table


def read_partial(filename, **filters):
    """
    Reads a pyam csv and returns a subset based on the filters given.

    Parameters
    ----------
    file : TYPE
        DESCRIPTION.
    filters : TYPE
        DESCRIPTION.

    Returns
    -------
    pyam.IamDataframe

    """
    import pyam

    dfs = list()
    for df in tqdm.tqdm(pd.read_csv(filename, chunksize=100000)):
        df_filtered = _filter(df, **filters)

        dfs.append(df_filtered)

    df_full = pd.concat(dfs)
    idf = pyam.IamDataFrame(df_full)

    return idf


def get_pathway_from_multiindex(index):
    return list(
        index.get_level_values("scenario") + "|" + index.get_level_values("model")
    )


def compute_ghg_emissions(
    idf,
    aggregated_variable="Emissions|Kyoto Gases",
    variables=["Emissions|CO2", "Emissions|CH4", "Emissions|N2O", "Emissions|F-Gases"],
    context="AR4GWP100",
    append=True,
):
    import pyam

    # make sure all variables exist in data
    for variable in variables:
        assert variable in idf.variable

    # Check that for each variable, there is no missing value somewhere
    if idf.filter(variable=variables).timeseries().isnull().sum().sum() != 0:
        missing_val = pd.DataFrame(
            idf.filter(variable=variables).timeseries().isna().sum(axis=1)
        )
        print(
            list(
                missing_val.loc[missing_val[0] == 1].reset_index()["model"]
                + missing_val.loc[missing_val[0] == 1].reset_index()["scenario"]
                + missing_val.loc[missing_val[0] == 1].reset_index()["variable"]
            )
        )

    org_timeseries = idf.timeseries()
    for unit in idf.unit:
        idf = idf.filter(variable=variables).convert_unit(
            unit, "Mt CO2eq/yr", context=context
        )

    if append:
        idf.aggregate(aggregated_variable, components=variables, append=True)
        ghg_timeseries = idf.timeseries()
        idx_to_add = ghg_timeseries.index.difference(org_timeseries.index)
        return pyam.IamDataFrame(
            org_timeseries.append(ghg_timeseries.loc[idx_to_add, :])
        )
    else:
        return idf.aggregate(aggregated_variable, components=variables)


def compute_ghg_excluding_landuse(idf):
    comp_data = (
        idf.filter(variable=["Emissions|Kyoto Gases", "Emissions|CO2|Land Use"])
        .convert_unit("Mt CO2/yr", "Mt CO2eq/yr", factor=1)
        .convert_unit("Mt CO2-equiv/yr", "Mt CO2eq/yr", factor=1)
    )
    comp_data.subtract(
        "Emissions|Kyoto Gases",
        "Emissions|CO2|Land Use",
        name="Emissions|Kyoto excl LULUCF",
        append=True,
        ignore_units=True,
    )
    return comp_data

