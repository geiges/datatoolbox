# 2) Tutorial -  Advanced integration of a data set

## General workfow steps

Convert data and manage quality

- numerical format
- defines unit
- Recognizable IDs for regions (ISO + predefined regions)

Mapping of meta data

- Mapping to required meta data: entity, category, scenario, model, source
- Storing additional meta data as required
- Tracking of who processed the data and when
- Origin of data ( URL for download or website)

Transparent documentation of read-in (ToDo)

## Data download
Human development index from https://hdr.undp.org/data-center

Old file name: "HDR21-22_Composite_indices_complete_time_series.csv"


## Understanding the data structure
- What is the naming convention?
- Is the data structured in columns or rows?
- What is the bests approach to read the required data?
- How to approach the conversion to the naming convention?


## Excercises: Data Read-in
- Download meta data
- Find mapping for column names to extract the indices for the individual 
datatables
- Extract data for
   - Inequality-adjusted Human Development index
   - Gender Inequality Index
   - Life Expectancy at Birth (years)
   - Gross National Income Per Capita (2017 PPP$)
- Create data source and commit table   

````


----- Solution below ----



















import os
import datatoolbox as dt
import pandas as pd


# config
year = 2024
source = f'HDI_{year}'
raw_folder = "/Users/andreasgeiges/Downloads"


# reading raw data
data_file = os.path.join(raw_folder, 'HDR23-24_Composite_indices_complete_time_series.csv')
meta_file = os.path.join(raw_folder, 'HDR23-24_Composite_indices_metadata.xlsx')


# mapping of entity naming
entity_mapping  = {'hdi' : 'Human_development_index',
                   'gii' : 'Gender_inequality_index',
                  'le' : 'Life_expectandy_birth', #Life Expectancy at Birth (years)
                  'gnipc' : 'Gross_national_income_per_capity', #Gross National Income Per Capita 
                }
                
# mapping of units
unit_mapping  = {'hdi' : '',
                   'gii' : '',
                  'le' : 'years',
                  'gnipc' : 'USD_ppp_2017'
                }
              
              
# convert  index to regional ISO codes

data = pd.read_csv(data_file, index_col=list(range(4)),encoding = "ISO-8859-1")
index_to_read = data.index.unique('iso3').intersection(dt.mapping.getValidSpatialIDs())

# extract individual entities

tables_to_commit = list()
for code, code_name in entity_mapping.items():
    columns_to_read = [col for col in data.columns if col[:-5] == code]
    
    df = data.loc[index_to_read,columns_to_read]
    df.columns = [int(x.split('_')[1]) for x in df.columns]
    df = df.idx.project('iso3')
    
    meta ={'entity' : code_name,
           'scenario' : 'Historic',
           'source' : source,
           'unit' : unit_mapping[code]} 
    
    table = dt.Datatable(df, meta = meta)
    
    tables_to_commit.append(table)       
    
    
    
# create source meta


sourceMeta = {
    'SOURCE_ID':source,
    'collected_by': 'AG',
    'date': dt.core.get_date_string(),
    'source_url': 'http://hdr.undp.org/en/data',
    'licence': 'open source',
}

# commit final tables
dt.commitTables(tables_to_commit, sourceMetaDict = sourceMeta, message='HDI_2024 data')
    
```

#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Created on Fri Nov 18 14:48:20 2022

@author: ageiges
"""


import datatoolbox as dt
import pandas as pd

import pandas as pd
import datatoolbox as dt
import xarray as xr
import datatoolbox as dt
from pandas_indexing  import accessors
#%%
meta_file = '/Users/andreasgeiges/Documents/python/ca_data_management/data/HDI/HDR21-22_Composite_indices_metadata.xlsx'
data_file = '/Users/andreasgeiges/Documents/python/ca_data_management/data/HDI/HDR21-22_Composite_indices_complete_time_series.csv'
year = 2021
source = f'HDI_{year}'

sourceMeta = {
    'SOURCE_ID':source,
    'collected_by': 'AG',
    'date': dt.core.get_date_string(),
    'source_url': 'http://hdr.undp.org/en/data',
    'licence': 'open source',
}
#%%
meta_data = pd.read_excel(meta_file, index_col =1).dropna()

codes_to_read = ['hdi', 'le', 'eys', 'mys', 'gnipc']

code_names = [meta_data.loc[x,'Full name'] for x in codes_to_read]
code_names = [x.split('(')[0].strip().replace(' ', '_') for x in code_names]

data = pd.read_csv(data_file, index_col=list(range(4)))
index_to_read = data.index.unique('iso3').intersection(dt.mapp.getValidSpatialIDs())


tables_to_commit = list()
for code, code_name in zip(codes_to_read, code_names):
    columns_to_read = [col for col in data.columns if col[:-5] == code]
    
    df = data.loc[index_to_read,columns_to_read]
    df.columns = [int(x.split('_')[1]) for x in df.columns]
    df = df.idx.project('iso3')
    
    meta ={'entity' : code_name,
           'scenario' : 'Historic',
           'source' : source} 
    
    table = dt.Datatable(df, meta = meta)
    
    tables_to_commit.append(table)
    
dt.commitTables(tables_to_commit, sourceMetaDict = sourceMeta, message='HDI_2021 data')
    