Documentation: https://docs.databricks.com/aws/en/dev-tools/cli/commands
databricks -h

Commands
---------
databricks auth login --host https://dbc-4cffbfe1-e9b8.cloud.databricks.com

databricks auth login --profile dev
databricks auth login --profile uat

databricks auth profiles

databricks bundle deploy --profile dev

databricks create schemas bronze <catalog_name>

Authentication
---------------
User to Machine - U2M
Machine to Machine - M2M

Databricks Asset Bundles (CICD)
-------------------------------

databricks bundle deploy --target 

- First create job manually and copy yaml code and use it across environments
- Make sure we provide relative paths for notebooks
