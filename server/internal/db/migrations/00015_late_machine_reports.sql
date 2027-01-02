-- +goose Up
SET lock_timeout = '5s';

-- A machine that joins with another key: what somebody saved for a port address was for the old installation and ends. What was made
-- by itself goes, and is made again for whoever may reach the machine then.
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION paperboat.end_browser_ports_of_moved_machine() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'paperboat', 'pg_catalog'
    AS $$
DECLARE ended text[];
BEGIN
 IF OLD.installation_generation IS DISTINCT FROM NEW.installation_generation THEN
  DELETE FROM lazy_access_policies WHERE machine_id = NEW.id AND deleted_at IS NULL AND authorization_source = 'machine_service';
 END IF;
 WITH gone AS (UPDATE lazy_access_policies p SET deleted_at = now(), updated_at = now(), generation = p.generation + 1
  WHERE p.machine_id = NEW.id AND p.deleted_at IS NULL RETURNING p.id)
 SELECT array_agg(gone.id) INTO ended FROM gone;
 UPDATE team_resource_grants g SET active = false, generation = g.generation + 1 WHERE g.resource_kind = 'lazy_policy' AND g.resource_id = ANY(ended) AND g.active;
 UPDATE team_resource_bindings b SET active = false, generation = b.generation + 1 WHERE b.resource_kind = 'lazy_policy' AND b.resource_id = ANY(ended) AND b.active;
 RETURN NULL;
END
$$;
-- +goose StatementEnd

CREATE OR REPLACE TRIGGER user_machines_end_browser_ports AFTER UPDATE OF owner_team_id, installation_generation ON paperboat.user_machines
    FOR EACH ROW WHEN ((old.owner_team_id, old.installation_generation) IS DISTINCT FROM (new.owner_team_id, new.installation_generation))
    EXECUTE FUNCTION paperboat.end_browser_ports_of_moved_machine();

-- When the machine said it, by its own clock; without a session nobody is signed in there.
ALTER TABLE paperboat.machine_sign_ins ALTER COLUMN session_id DROP NOT NULL, ADD COLUMN reported_at timestamp with time zone DEFAULT now() NOT NULL;
