# Why Databricks (`full`) is failing, and how to check it

**Known (read from the workspace, 2026-12-26).** The token works and the pipeline is found. Every
`babel-lake` update dies before any of our SQL runs:

> Failed to create a cluster because you've exceeded resource limits: RESOURCE_EXHAUSTED: Cannot
> create the resource, please try again later.

A second pipeline (`babel-bronze-live`) failed the same way on 2026-12-13, so this is the account's
compute, not our pipeline code.

**Not known: why it lasts.** Databricks says exceeding the Free Edition quota stops compute for the
rest of the day, or in extreme cases the rest of the month
([limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)). Ours has
been blocked since 2026-11-15, past a month end, so a normal reset does not explain it.

## Check, in this order (workspace UI)
1. **Banners and "Verify identity" (top bar).** Look for a quota or suspension notice. Verifying
   through LinkedIn can raise some limits; it shares your name and email with Databricks.
2. **Anything else using compute.** Compute, SQL Warehouses, Jobs & Pipelines, Apps, Serving: stop
   what you don't need. Free Edition allows one active pipeline per type.
3. **Is all compute blocked, or only pipelines?**
   - SQL editor, Starter Warehouse: `SELECT 1`
   - New notebook on serverless: `print(1)`

| Result | Meaning | Do |
| --- | --- | --- |
| Both fail | Whole account blocked | Step 4 |
| Both work | Only pipelines blocked | Jobs & Pipelines > `babel-lake` > Start, then read the error in its event log |
| Pipeline works too | Block lifted | Retry the project (below) |

4. **Ask Databricks.** Free Edition has no guaranteed support, so post on the Databricks Community
   forum: the error above, "since 2026-11-15, across a month end". Leave out the workspace URL and
   token.

## Retry the project
```
gh workflow run publish.yml -R azzammasood/babel-lag-pipeline -f want=full
```
Worked: the log says `produced_by=full` and issue #3 closes itself. Failed: it publishes `free` as
usual, so trying is safe. The schedule also retries every 6 hours.

## If you see a different error
| Error | Cause | Fix |
| --- | --- | --- |
| HTTP 401 / 403 | Token expired, revoked or lacking rights | New token; update `.env` and the `DATABRICKS_TOKEN` secret |
| Pipeline stayed busy | Another update is running | Stop it in the UI, retry |
| SQL or table error in the event log | Our code | Fix it here; compute is working |

The fallback reason in issue #3 only says "Update ... is FAILED"; the real cause is in the event log.
