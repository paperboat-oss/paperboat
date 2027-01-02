-- +goose Up
SET lock_timeout = '5s';

-- When the machine said it, by its own clock; without a session nobody is signed in there.
ALTER TABLE paperboat.machine_sign_ins ALTER COLUMN session_id DROP NOT NULL, ADD COLUMN reported_at timestamp with time zone DEFAULT now() NOT NULL;
