-- AUTO-GENERATED schema DDL snapshot. Do not edit by hand.
-- Refresh by rerunning the snapshot test with TD_SNAPSHOT_UPDATE=1.

DROP TABLE "connection_probes"

ALTER TABLE "connection_catalogs" DROP COLUMN "last_probe_id", ADD COLUMN "metadata_attempted_on" timestamp with time zone NULL, ADD COLUMN "metadata_failures" integer NOT NULL DEFAULT 0, ADD COLUMN "metadata_in_flight" bool NOT NULL DEFAULT FALSE, ADD COLUMN "refresh_requested_on" timestamp with time zone NULL

UPDATE tabsdata_system SET value = '30' WHERE name = 'db_version'
