# Databricks notebook source
import sys, os
includes_dir = "./Includes"
config_version = "7"
# Local VS Code kernels may not start in the notebook's folder; chdir there so ./Includes resolves.
_nb_file = get_ipython().user_ns.get("__vsc_ipynb_file__")
if _nb_file:
    os.chdir(os.path.dirname(_nb_file))
sys.path.insert(0, os.path.abspath('.'))
config_path = f"{includes_dir}/config/config-{config_version}.yaml"

from Includes._lib.library_installer import install_libraries
install_libraries(config_path)

# COMMAND ----------

# Restart Python only on Databricks compute; via Databricks Connect (local VS Code)
# dbutils.library is unavailable and packages already come from the local .venv.
import os
if "DATABRICKS_RUNTIME_VERSION" in os.environ:
    dbutils.library.restartPython()

# COMMAND ----------

import os, sys
includes_dir = "./Includes"
config_version = "7"
# Local VS Code kernels may not start in the notebook's folder; chdir there so ./Includes resolves.
_nb_file = get_ipython().user_ns.get("__vsc_ipynb_file__")
if _nb_file:
    os.chdir(os.path.dirname(_nb_file))
sys.path.insert(0, os.path.abspath('.'))

config_path = f"{includes_dir}/config/config-{config_version}.yaml"

# COMMAND ----------

from Includes import setup_demo_environment

env = setup_demo_environment(
    config_path=config_path,
)
catalog_name = env["catalog_name"]
schema_name  = env["schema_name"]
username     = env["username"]
mlflow_experiment_path = env["mlflow_experiment_path"]