# UK Road Safety 2023-2025

B142 Data Integration individual project.

**Student:** <Name Surname>, <GH number>
**Dataset:** Road Safety Data (STATS19), Department for Transport, 2023-2025. Three tables: collisions, vehicles, casualties.
Source: https://www.gov.uk/government/statistical-data-sets/road-safety-open-data (Open Government Licence v3.0)
**Video:** will be added later

The code is in `B142_project.dbc`. To open it in Databricks: Workspace > Import > choose the file.

## Work log
| Date | What I did |
|---|---|
| 03.12 | Picked the dataset, made a plan |
| 04.12-08.12 | Break |
| 09.12 | Created the repo, loaded the data (9 CSV files, uploaded to the volume from my laptop because the cluster has no internet), first look, bronze tables. Fixed types for collision_ref_no and adjusted_severity, now 0 bad rows |
| 10.12 | Profiling, cleaning, silver tables |
| 11.12 | Lookup table, joins of the three tables |
| 12.12 | Analysis questions 1-5 |
| 14.12 | Analysis questions 6-8 |
| 16.12 | Analysis questions 9-10, charts |
| 16.12 | Optimisation, Parquet export |
