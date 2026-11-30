# Logger review: site and year filters (plan, built 2026-11-25)

Status 2026-11-30: built as the Estuary, Year and Submission ID dropdowns in the left panel
(commits `32e09cd`, `ffe6c33`, `9c675a5`, `7156531`). The Status (reviewed / not reviewed) dropdown
was removed for now (`37a4045`). The rest of this file is the original plan.

Requested by Jan on 2026-11-13. The reviewer picks a site, then a year that
site has data for, then a submission ID to review. The site and year pickers
come before the existing submission picker.

## What we know (read-only checks, 2026-11-13)

- `sde.tbl_wq_logger_raw` has 2,637,138 readings on or after 2023-01-01,
  across 387 submissions. Its only useful index is on `submissionid`, so any
  query by site or year reads the whole table. A full count took about 28 s.
- One grouped query returns submission, site and year together:

  ```sql
  SELECT submissionid, siteid, extract(year FROM samplecollectiontimestamp)::int AS year, count(*)
  FROM sde.tbl_wq_logger_raw
  WHERE samplecollectiontimestamp >= '2023-01-01' AND submissionid IS NOT NULL
  GROUP BY 1, 2, 3;
  ```

  It took about 23 s, close to the roughly 20 s the current ID scan takes.
- Those numbers cover only the first 200 rows of that result, because
  `dbq.py` stops at 200 rows by default and the full result was not
  checked. In those rows (177 submissions):
  - 18 sites, years 2023 to 2025, and no submissions with a blank `siteid`.
  - No submission covers more than one site.
  - 23 submissions cover more than one year. A submission like that shows
    up under every year it has readings for.
  - Rerun the query with `--limit 100000` before building, to confirm.
- Site and year come from the raw readings, not `submission_tracking_table`.
  Some submissions have no tracking row (`login_siteid` can be missing).

## Plan

1. **Store** (`proj/logger_review_lib/store.py`): replace the recursive ID
   scan in `eligible_submission_ids` with the grouped query above. It returns
   the same ID list, newest first, plus a map from each submission to its
   site and years. The run time stays about the same.
2. **Cache** (`proj/logger_review.py`): keep the site and year map in the
   same 5-minute cache as the IDs (`_ids_cache`), and warm both at sign-in.
3. **API**:
   - New `GET /logger-review/api/filters`: returns each site with its years,
     plus the estuary name from `sde.search` (already read by `fetch_sites`)
     for readable labels.
   - `GET /logger-review/api/submissions`: add optional `siteid` and `year`
     filters, applied to the cached IDs before `list_submissions` runs. Reject
     unknown values with a 400.
4. **Page** (`proj/templates/logger_review.html`):
   - Add Site and Year dropdowns above Submission ID.
   - Changing the site refills Year with only that site's years and clears
     the selected submission.
   - Changing the year refills the submission list.
   - Keep the full-page loading overlay while filters and the list load.
5. **Tests** (`tests/logger_review/`):
   - Store mapping and `/filters` output.
   - Filtered `/submissions` results, including bad values.
   - A submission that covers two years appears under both.
   - Page behavior for site → year → submission, including resetting the
     choices below when one above changes.
6. **Deploy** the usual way: push `dev`, pull on nexus, restart
   `empachecker`. No database change is needed, because it uses the same
   tables and the same read-only access.

## Open questions for Duy or Jan

- Should Site and Year start as "All", so today's full list still works,
  or should picking a site be required?
- Should labels show the site ID only (`SC-BOL`) or include the estuary
  name?
- Should the selections stay put after finalizing a submission, so the
  reviewer can move to the next one in the same site and year?
