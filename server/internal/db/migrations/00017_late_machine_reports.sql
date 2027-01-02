-- +goose Up
SET lock_timeout = '5s';

-- A machine that joins with another key: a port address that was made by itself goes, and is made again for whoever may reach the
-- machine then. One that somebody saved was for the old installation; it refuses until it is saved again.
-- +goose StatementBegin
CREATE FUNCTION paperboat.end_automatic_ports_of_reinstalled_machine() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'paperboat', 'pg_catalog'
    AS $$
BEGIN
 DELETE FROM lazy_access_policies WHERE machine_id = NEW.id AND deleted_at IS NULL AND authorization_source = 'machine_service';
 RETURN NULL;
END
$$;
-- +goose StatementEnd
CREATE TRIGGER user_machines_end_automatic_ports AFTER UPDATE OF installation_generation ON paperboat.user_machines
    FOR EACH ROW WHEN (old.installation_generation IS DISTINCT FROM new.installation_generation)
    EXECUTE FUNCTION paperboat.end_automatic_ports_of_reinstalled_machine();

-- When the machine said it, by its own clock; without a session nobody is signed in there.
ALTER TABLE paperboat.machine_sign_ins ALTER COLUMN session_id DROP NOT NULL, ADD COLUMN reported_at timestamp with time zone DEFAULT now() NOT NULL;
