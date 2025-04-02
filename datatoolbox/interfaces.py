#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Created on Tue Mar 19 09:58:27 2019

@author: Andreas Geiges
"""

import pandas as pd

# %%  Xarray
from datatoolbox import data_structures
from .data_structures import Datatable, TableSet
from .util import isin

class _Xarray:
    to_Xarray = data_structures.to_XDataArray

# %%

class IAMC_PYAM:
    def __init__(self):
        self.entityDict = self._mapped_entities()

    def _mapped_entities(self):
        """
        Entities that are commonly used. Keys are the original code and
        values are the datatools equivalent
        """
        eDict = {
            # Emissions
            "Emissions|CO2": "Emissions|CO2",
            "Emissions|CH4": "Emissions|CH4",
            "Emissions|NOx": "Emissions|NOx",
            "Emissions|NH3": "Emissions|NH3",
            "Emissions|CO": "Emissions|CO",
            "Emissions|BC": "Emissions|BC",
            "Emissions|N2O": "Emissions|N2O",
            "Emissions|KYOTOGHG_AR4": "Emissions|KYOTOGHG_AR4",
            "Emissions|KYOTOGHGAR4": "Emissions|KYOTOGHG_AR4",
            "Emissions|CO|AFOLU": "Emissions|CO|AFOLU",
            "Emissions|SF6": "Emissions|SF6",
            "Emissions|OC": "Emissions|OC",
            "Emissions|HFC": "Emissions|HFC",
            "Emissions|KYOTOGHG_AR5": "Emissions|KYOTOGHG_AR5",
            "Emissions|Sulfur": "Emissions|Sulfur",
            "Emissions|CO|Energy": "Emissions|CO|Energy",
            "Emissions|F-Gases": "Emissions|F-Gases",
            "Emissions|Sulfur|AFOLU": "Emissions|Sulfur|AFOLU",
            "Emissions|VOC": "Emissions|VOC",
            "Emissions|PFC": "Emissions|PFC",
            # Energy
            "Primary_Energy": "Primary_Energy",
            "Secondary_Energy": "Secondary_Energy",
            "Final Energy"
            # Temperature assessment
            "Global_mean_temperature": "Global_mean_temperature",
            # Misc
            "GDP|MER": "GDP|MER",
            "GDP|PPP": "GDP|PPP",
            "Subsidies": "Subsidies",
            "Investment": "Investment",
            "Population": "Population",
            "Price|Carbon": "Price|Carbon",
            "Carbon_Sequestration": "Carbon_Sequestration",
            # Testing
            "Numbers": "Numbers",
        }

        return eDict

    def _split_variable(self, variable):
        for key in self.entityDict.keys():
            if key in variable:
                category = variable.replace(key, "").lstrip("_").lstrip("|")
                entity = self.entityDict[key]
                return entity, category
        else:
            return None, None

    def from_IamDataFrame(self, idf):
        """Extracts a consistent time-series for a unique variable from ``idf``

        Parameters
        ----------
        idf : pyam.IamDataFrame
            pyam data frame from which to extract

        Returns
        -------
        TableSet
        Returns the extracted data as tableset

        """

        timeseries = idf.timeseries()
        meta_columns = set(timeseries.index.names).difference({"region"})

        datatables = TableSet()
        for model, scenario in idf.index:
            pathway = f"{scenario}|{model}"
            extra_meta = idf.meta.loc[model, scenario].to_dict()

            for variable in idf.variable:
                data = timeseries.loc[
                    isin(model=model, scenario=scenario, variable=variable)
                ]
                if data.empty:
                    continue
                print(variable)
                meta = {
                    "pathway": pathway,
                    **extra_meta,
                    **{
                        k: v
                        for k, v in zip(data.index.names, data.index[0])
                        if k in meta_columns
                    },
                }
                entity, category = self._split_variable(variable)
                if entity is not None:
                    meta["entity"] = entity
                    meta["category"] = category

                table = Datatable(data.droplevel(list(meta_columns)), meta=meta)

                try:
                    tableKey = table.generateTableID()
                except Exception:
                    tableKey = "__".join([variable, pathway])

                datatables[tableKey] = table.clean()

        return datatables


def read_long_table(longDf, relationList):
    """
    Function to  convert long table input to homogeneous data tables

    Tables are split according the column variable of the iamcData table.
    The following colums are expected ['model', 'scenario', 'region', 'variable', 'unit']
    and a variable amount of year columns.
    The relationList maps which variable name is mapped to which output table.
    """
    import datatoolbox as dt

    requiredColumns = set(
        ["model", "scenario", "region", "variable", "unit", "value", "year"]
    )

    outTables = list()

    if not set(longDf.columns) == requiredColumns:
        raise (
            BaseException("Input data must have this columns" + str(requiredColumns))
        )

    for varName in relationList:
        if varName not in list(longDf.loc[:, "variable"]):
            raise (
                BaseException(
                    'Required variable "{}" not found in input table'.format(varName)
                )
            )
        ids = longDf.loc[:, "variable"] == varName
        idx0 = longDf.index[ids][0]
        dataExtract = longDf.loc[ids, :].pivot(
            index="region", columns="year", values="value"
        )
        # dataExtract.index= longDf.region[ids]
        dataExtract.columns = dataExtract.columns.astype(int)

        # asserting that the unit, scenario and model data is only containing
        #  the same value
        assert longDf.unit[ids].nunique() == 1
        assert longDf.scenario[ids].nunique() == 1
        assert longDf.model[ids].nunique() == 1

        meta = dict()
        meta["entity"] = varName
        meta["model"] = longDf.loc[idx0, "model"]
        meta["scenario"] = longDf.loc[idx0, "scenario"]
        meta["unit"] = longDf.loc[idx0, "unit"]

        outTables.append(dt.Datatable(dataExtract, meta=meta))

    return outTables


# matlab = _matlab()
# emission_module = _EmissionModulePIK()
xarray = _Xarray()

pyam = IAMC_PYAM()


if __name__ == "__main__":

    longDf = pd.read_csv("data/long_test_data.csv")
    outTables = read_long_table(longDf, ["CH4|AGR", "CH4|DOM"])
