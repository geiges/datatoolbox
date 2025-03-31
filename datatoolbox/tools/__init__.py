#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Created on Tue Oct 27 11:05:30 2020

@author: ageiges
"""

from . import for_datatables
from . import html
from . import install_support
from . import pandas
from . import pyam
from . import word
from . import xarray

import time as _time

tt = _time.time()
import pint_xarray

from datatoolbox import config as _config
from datatoolbox.core import unit_registry

# %% optional


pint_xarray.accessors.setup_registry(unit_registry.ur)
pint_xarray.unit_registry = unit_registry.ur
pint_xarray.accessors.default_registry = unit_registry.ur

if _config.DEBUG:
    print("Tools initialised in {:2.4f} seconds".format(_time.time() - tt))
