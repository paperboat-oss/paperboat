-- +goose Up
-- The phone's number of its latest visit: a goodbye with a lower one is late (usermachines/phones.go).
SET lock_timeout = '5s';
ALTER TABLE paperboat.phones ADD COLUMN visit bigint DEFAULT 0 NOT NULL;
