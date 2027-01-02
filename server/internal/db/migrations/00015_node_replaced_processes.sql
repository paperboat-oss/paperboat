-- +goose Up
-- The processes that no longer have the node, the last one first, and when one of them last asked for it
-- (RegisterControlTunnelNode).
SET lock_timeout = '5s';
ALTER TABLE paperboat.control_tunnel_nodes ADD COLUMN replaced_epochs text[] DEFAULT '{}'::text[] NOT NULL,
    ADD COLUMN replaced_asked_at timestamp with time zone;
