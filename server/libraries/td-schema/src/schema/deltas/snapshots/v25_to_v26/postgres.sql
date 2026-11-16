-- AUTO-GENERATED schema DDL snapshot. Do not edit by hand.
-- Refresh by rerunning the snapshot test with TD_SNAPSHOT_UPDATE=1.

CREATE FUNCTION td_mint_id(instant timestamptz) RETURNS text
LANGUAGE sql VOLATILE PARALLEL SAFE AS $$
  SELECT string_agg(substr('0123456789abcdefghijklmnopqrstuv', substring(bits FROM i * 5 + 1 FOR 5)::int + 1, 1), '' ORDER BY i)
  FROM (
    SELECT ('x' || encode(set_bit(set_bit(
      overlay(uuid_send(gen_random_uuid())
        PLACING substring(int8send(floor(extract(epoch FROM instant) * 1000)::bigint) FROM 3) FROM 1 FOR 6),
      52, 1), 53, 1), 'hex'))::bit(128) || B'00' AS bits
  ) AS uuid, generate_series(0, 25) AS i
$$

ALTER TABLE "sessions" ADD COLUMN "id" text NULL COLLATE "C"

UPDATE "sessions" SET "id" = td_mint_id(created_on)

ALTER TABLE "sessions" DROP CONSTRAINT "sessions_pkey"

ALTER TABLE "sessions" ADD PRIMARY KEY ("id")

ALTER TABLE "sessions" ADD CONSTRAINT "sessions_access_token_id_key" UNIQUE ("access_token_id")

ALTER TABLE "user_ui_data" ADD COLUMN "id" text NULL COLLATE "C"

UPDATE "user_ui_data" SET "id" = td_mint_id(modified_on)

ALTER TABLE "user_ui_data" DROP CONSTRAINT "user_ui_data_pkey"

ALTER TABLE "user_ui_data" ADD PRIMARY KEY ("id")

ALTER TABLE "user_ui_data" ADD CONSTRAINT "user_ui_data_user_id_key" UNIQUE ("user_id")

ALTER TABLE "connection_catalogs" ADD COLUMN "id" text NULL COLLATE "C"

UPDATE "connection_catalogs" SET "id" = td_mint_id(updated_on)

ALTER TABLE "connection_catalogs" DROP CONSTRAINT "connection_catalogs_pkey"

ALTER TABLE "connection_catalogs" ADD PRIMARY KEY ("id")

ALTER TABLE "connection_catalogs" ADD CONSTRAINT "connection_catalogs_connection_id_key" UNIQUE ("connection_id")

DROP FUNCTION td_mint_id(timestamptz)

UPDATE tabsdata_system SET value = '26' WHERE name = 'db_version'
