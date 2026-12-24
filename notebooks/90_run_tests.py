# Databricks notebook source
# MAGIC %md
# MAGIC # Run the unit tests here
# MAGIC No local setup needed. Set `folder` to `exercises` when you work on the AI-code review exercise.

# COMMAND ----------

# MAGIC %pip install -q pytest

# COMMAND ----------

import os
import sys

import pytest

sys.dont_write_bytecode = True
dbutils.widgets.text("folder", "tests")
sys.path.insert(0, os.path.abspath("../src"))
code = pytest.main([os.path.abspath(f"../{dbutils.widgets.get('folder')}"), "-v", "-p", "no:cacheprovider"])
if code != 0:
    raise RuntimeError("Some tests failed. Read the output above.")
