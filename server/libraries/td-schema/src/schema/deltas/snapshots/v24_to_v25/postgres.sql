-- AUTO-GENERATED schema DDL snapshot. Do not edit by hand.
-- Refresh by rerunning the snapshot test with TD_SNAPSHOT_UPDATE=1.

ALTER TABLE "users" ADD COLUMN "session_epoch" bigint NOT NULL DEFAULT 0

ALTER TABLE "sessions" ADD COLUMN "user_epoch" bigint NOT NULL DEFAULT 0

UPDATE tabsdata_system SET value = '25' WHERE name = 'db_version'
