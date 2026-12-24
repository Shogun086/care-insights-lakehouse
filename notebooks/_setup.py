# Databricks notebook source
# Shared by every notebook: reads job parameters and makes src/ importable.
import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

for _name, _default in [("catalog", "workspace"), ("bronze", ""), ("silver", ""), ("gold", "")]:
    dbutils.widgets.text(_name, _default)
catalog, bronze, silver, gold = (dbutils.widgets.get(n) for n in ("catalog", "bronze", "silver", "gold"))
if not (bronze and silver and gold):
    raise ValueError("Run this through its job, or fill in the bronze, silver and gold boxes at the top "
                     "with the schema names shown in Catalog Explorer.")

BRONZE, SILVER, GOLD = f"{catalog}.{bronze}", f"{catalog}.{silver}", f"{catalog}.{gold}"
LANDING = f"/Volumes/{catalog}/{bronze}/landing"
MODEL_NAME = f"{SILVER}.readmission_model"


def param(name, default):
    dbutils.widgets.text(name, default)
    return dbutils.widgets.get(name)
