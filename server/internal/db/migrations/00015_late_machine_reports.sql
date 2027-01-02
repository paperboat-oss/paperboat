-- +goose Up
SET lock_timeout = '5s';

-- A machine that joins with another key has no port addresses left: each was for the installation it was made on, and one that
-- stays refuses everybody and is in the way of a new one.
CREATE OR REPLACE TRIGGER user_machines_end_browser_ports AFTER UPDATE OF owner_team_id, installation_generation ON paperboat.user_machines
    FOR EACH ROW WHEN ((old.owner_team_id, old.installation_generation) IS DISTINCT FROM (new.owner_team_id, new.installation_generation))
    EXECUTE FUNCTION paperboat.end_browser_ports_of_moved_machine();

-- When the machine said it, by its own clock; without a session nobody is signed in there.
ALTER TABLE paperboat.machine_sign_ins ALTER COLUMN session_id DROP NOT NULL, ADD COLUMN reported_at timestamp with time zone DEFAULT now() NOT NULL;
