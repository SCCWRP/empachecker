# EMPA Data Checker

This checker application is basically a refactoring of the original checker application developed by SCCWRP for Bight 2018 and the SMC regional monitoring programs.  
(That repository is private)   

This application is designed mainly to shorten the QA/QC processes which always come with collection of environmental data.

This repository is more or less a template to set up checker applications for different projects. 


## How it works
### Database

When a data checking application is created, it is associated with a PostgreSQL geodatabase. Specifically they are ESRI's enterprise geodatabases. Those databases are created with SCCWRP's own jupyter notebooks on our own Arc GIS portal server (gis.sccwrp.org). These notebooks are not publicly accessible, nor can we publish them, but they are created with the ArcPy library which is a non-open source ESRI product. 

This solution of using the checker application with an ESRI enterprise geodatabase is not necessarily the only option, as there are likely other ways we may have implemented this applciation completely with only open source projects, such as QGIS. We have not explored this route nor have we had a need to, but it would be possible to fork this repository and adapt the code to work with that kind of a database. Depending on the type of data being collected, it may not even be of any advantage to use a geodatabase at all.  

Many of our databases are hosted with Amazon RDS, or locally behind our own firewall.

### Checking System
Data submissions are divided into categories which we call data types or data sets. These are named groupings of tables in the database. A typical example would be that chemistry data (lab results) and the associated meta data need to be submitted together, so the two tables would be grouped and called "chemistry"   

Template files are provided to users for them to fill data in with. These template files provided to the user must match the column headers of the database tables. The first thing the checker does is check to make sure the column headers match with tables in the database, and after that, it makes sure that the tabs in the excel file match at least one of the grouping of tables provided in the "DATASETS" in the app's configuration. 

For this process to work, it is important that the tables in the database follow the naming convention that all tables which are intended to receive data from the checker application are prefixed with "tbl_"  
(We can most likely adjust it so anyone who deploys the app can adjust the prefix as well, but there is no need for us to focus on that at this moment)

Template files are provided to users for them to fill data in with. These template files provided to the user must match the column headers of the database tables. The first thing the checker does is check to make sure the column headers match with tables in the database, and after that, it makes sure that the tabs in the excel file match at least one of the grouping of tables provided in the "DATASETS" in the app's configuration. For this process to work, it is important that the tables in the database follow the naming convention.

After matching the tables to a dataset, it then checks the data in the tables against the schema in the database. It checks primary keys, foregin keys, datatypes of columns, as well as length and precision of columns. The application refers to these QA/QC checks as "Core Checks" as these are the most basic requirements the data must meet. If it does not meet the requirements and rules laid out by the database schema, then the data could not even go into the tables even if we tried to insert the data without the checker app.  

Foreign key "Core Checks" are essentially "lookup list" checks. To restrict values that can go into a column, we create lookup lists in the database, prefix the table names with "lu_" and make the primary key column the one which contains the values we want to restrict the user to. We then place a foreign key constraint on the column for which we want to restrict the values, referencing the primary key column of the "lu_" table. 

If the data meets these core requirements, the data then enters the stage of "Custom Checks" which are additional QA/QC checks provided by a scientist, project manager, or anyone else with authority to decide additional requirements for data acceptance.

If the data meets these requirements, then the user will be prompted with a "Final Submit" button, which will insert their data into their respective tables in the database, and they will receive a confirmation email of their submission.

### Additional info
The application is deployed using docker, and the Dockerfile is included in the repository. Within the Dockerfile, there is an example of a deployment script at the bottom, commented out. There are certain environment variables that need to be in the os environment in order for the app to run correctly, such as the database connection information, and the flask app secret key.

This application runs on the Flask microframework, which is a web application framework for python. We use the pandas library to read in the user's data and check the dataframes, and to load the data to the tables. The database connection in the application is a SQLAlchemy Engine object, which gets used by pandas.

Contributors: 
- Paul Smith (pauls@sccwrp.org)
- Robert Butler (robertb@sccwrp.org)
- Duy Nguyen (duyn@sccwrp.org)
- Zaib Quraishi (zaibq@sccwrp.org)


## Logger expert review

The logger review tool is part of this checker at `/empachecker/logger-review`.
`proj/logger_review.py` registers its page, sign-in and review API. The templates
are `proj/templates/logger_review*.html`, assets are in `proj/static/logger_review/`,
and SQL, QC, threshold conversion and removal code live in `proj/logger_review_lib/`.
It reuses the checker database engine, mail settings and signed session. Duy and Jan
start with Email and Sign In. Approved emails receive a single-use code and then see
only the code form and confirmation; unauthorized emails receive a clear error at the email step. Codes last 10 minutes, permit five attempts
and run in the existing single uWSGI process. Sessions last 12 hours.

For Jan and Nicholas's test review the tool opens only the 5 submissions in
`REVIEW_SUBMISSION_IDS` (`proj/logger_review.py`): the list, review, decision and Unit Review
endpoints treat any other id as not found. Set `LOGGER_REVIEW_SUBMISSION_IDS` to `null` in
`proj/config/config.json` (or `REVIEW_SUBMISSION_IDS = None`) to open every eligible submission
again.

Removal periods saved in any other submission's review at the same estuary (same main `siteid`) that overlap the open
submission's readings are offered in the Review Panel as "Removed from other submissions" (`GET /logger-review/api/submissions/<id>/related-removals`);
the reviewer confirms each one with "Remove here too" and it is added to this submission clipped to its readings.

The left panel picks a submission with Site, Year and Submission ID dropdowns (plus a Status filter that
narrows the Submission ID list). `GET /logger-review/api/submissions` adds `siteId`, `estuaryName`,
`sensorType` and `years` to each item, computed by `Store.submission_sites` from the raw rows of the page of
ids returned (cost grows with the number of raw rows of those ids, so it is cheap for the 5 test submissions).

Each series has a unit question above its threshold table: answer Yes and pick a unit (the recorded unit first,
then the other allowed units from the checker's `lu_*_unit` tables) to request a unit change. The request is emailed
to the data manager and does not change thresholds, flags, the plot or the data: the page keeps the recorded unit
and the thresholds as reviewed, and finalization ignores the choice. The choice is saved only as a `unit` key in
that series' block of the draft's `thresholds` (No clears it); the app never writes the raw or unit review tables
for it. Clicking Finalize this parameter with a unit that differs from the recorded one calls
`POST /logger-review/api/submissions/<sid>/unit-change`, which emails an UPDATE script for
`sde.tbl_wq_logger_raw` (to `duyn@sccwrp.org`, or app config `LOGGER_REVIEW_UNIT_EMAIL`) through the checker's mail
settings, once per series and unit (recorded as `unit_request_sent` in the draft thresholds).

Default QC thresholds are read from `sde.lu_wq_logger_qc_threshold` on every submission load
(one row per parameter, region `All`; a named-region row such as South overrides the range only;
a null limit means no limit). Change thresholds by updating that table, no deploy needed. While
the table does not exist the tool falls back to `proj/logger_review_lib/thresholds_main.json`,
which also serves the tests. Created by
`database-admin/db/empa/logger-qc-threshold-lookup/create_threshold_lookup.sql`.

Review decisions and periods are saved in `sde.tbl_wq_logger_review` and
`sde.tbl_wq_logger_review_period`; finalized copies go in `sde.tbl_wq_logger_final`.
**Testing phase:** while Jan and Nicholas test the app, these three tables carry a `_test` suffix
(`TEST_SUFFIX` in `proj/logger_review_lib/store.py`), throwaway copies created by
`database-admin/db/empa/logger-review-test-tables/create_test_tables.sql`. Once both give an OK, set
`TEST_SUFFIX = ""`, deploy, and drop the `_test` tables.
Every parameter (series) of a submission has a Reviewed checkbox, saved with the draft in the
`reviewed_parameters` jsonb column of `sde.tbl_wq_logger_review` (a list of series keys). Finalize
and Finalize but need another QA are disabled until all are checked, and the decision endpoint
returns 409 `parameters_not_reviewed` otherwise; Reject needs no checks. Add the column with
`database-admin/db/empa/logger-review-reviewed-parameters/add_reviewed_parameters.sql`; until it exists
the app saves reviews without it and does not enforce the rule on the server (it logs a warning).
Raw data are unchanged. The review tables, their audit triggers and
`idx_tbl_wq_logger_raw_submissionid` must exist before use. The runtime role needs
review/final table DML plus audit and identity-sequence privileges. Submissions with
readings from 2023 onward appear in the list, including those without tracking rows.
A full-page loading overlay blocks interaction until the submission list and initial selected
submission have loaded.
Errors and empty results are shown explicitly. The current limit is 100,000 rows per submission. Multi-sensor submissions can be
viewed and drafted, but decisions remain blocked.

The Unit Review tab lists logger sensor series whose mean is 10x or more above or below the usual
mean (the median of all series means for the same parameter and unit) and records the correct unit
for each in `sde.tbl_wq_logger_unit_review`. Refresh list reruns the check over the whole raw table
(about 3 minutes, in a background thread) and never overwrites recorded units. Allowed units come
from the checker's `lu_*_unit` lookup tables. Raw data is unchanged. The table must exist before use
(`database-admin/db/empa/logger-unit-review/create_unit_review_table.sql`).

Tests are in `tests/logger_review/`. Run them with the existing checker image's
dependencies and a test-only virtual environment with `pytest==8.3.5`; Node
`22.14.0` runs the JavaScript QC and mock DOM checks. The real app import check
requires `LOGGER_REVIEW_IMPORT_APP=1` and a throwaway source copy with dummy
configuration. No live database or email is needed by these tests.

Deploy through the existing `dev` checkout: commit and push `dev`, pull with
`git pull --ff-only` in `/var/www/empa/checker` on nexus, then
`sudo docker restart empachecker`. Its existing source mount serves the new files,
so no separate image, container or nginx route is required. Retain the previous
commit for rollback; revert the deployment commit, push, pull and restart.
