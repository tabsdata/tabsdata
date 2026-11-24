-- AUTO-GENERATED schema DDL snapshot. Do not edit by hand.
-- Refresh by rerunning the snapshot test with TD_SNAPSHOT_UPDATE=1.

ALTER TABLE "logical_function_run_inputs" ADD COLUMN "gate" text NOT NULL DEFAULT 'FD'

UPDATE "logical_function_run_inputs" SET "gate" = 'FC' WHERE "logical_function_run_id" IN (SELECT "logical_function_runs"."id" FROM "logical_function_runs" INNER JOIN "functions" ON "functions"."id" = "logical_function_runs"."function_version_id" WHERE "functions"."decorator" = 'S')

ALTER TABLE "logical_function_run_inputs" ALTER COLUMN "gate" SET DEFAULT NULL

UPDATE tabsdata_system SET value = '29' WHERE name = 'db_version'
