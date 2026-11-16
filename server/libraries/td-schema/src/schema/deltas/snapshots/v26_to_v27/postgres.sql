-- AUTO-GENERATED schema DDL snapshot. Do not edit by hand.
-- Refresh by rerunning the snapshot test with TD_SNAPSHOT_UPDATE=1.

DELETE FROM "sessions" WHERE "status" <> 'a'

DELETE FROM "sessions" WHERE "user_id" NOT IN (SELECT "id" FROM "users")

ALTER TABLE "sessions" DROP COLUMN "status", DROP COLUMN "status_change_on"

ALTER TABLE "sessions" ADD CONSTRAINT "sessions_user_id_fkey" FOREIGN KEY ("user_id") REFERENCES "users" ("id") ON DELETE CASCADE ON UPDATE RESTRICT

UPDATE tabsdata_system SET value = '27' WHERE name = 'db_version'
