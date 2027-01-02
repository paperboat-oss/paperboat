-- +goose Up
-- The team's number was in every private access session's fence, so an invitation, a new member or a new machine ended them all and the
-- relays cut everyone. Whether a right is there is read whenever something changes; the fence holds only what that answer cannot show.
SET lock_timeout = '5s';

-- [role, membership, binding, policy version or grant, groups]. A published network or exit node stays open to somebody who lost
-- one address behind it: there the person's role and the groups that a rule names are part of the fence.
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION paperboat.machine_service_team_fence(actor text, machine text, kind text, source text, team text) RETURNS text
    LANGUAGE sql STABLE
    SET search_path TO 'paperboat', 'pg_catalog'
    AS $$
 SELECT CASE WHEN team IS NULL THEN 'personal' ELSE (
 SELECT jsonb_build_array(CASE WHEN kind IN ('lan_service','exit') THEN CASE WHEN t.owner_account=actor THEN 'owner' ELSE member.role END END,
 member.membership_generation,b.generation,
 CASE WHEN kind IN ('automatic','lan_service','exit') THEN (SELECT p.version FROM workspace_policies p WHERE p.team_id=t.team_id)
 ELSE (SELECT max(g.generation) FROM team_resource_grants g WHERE g.team_id=t.team_id AND g.account_id=actor AND g.resource_kind=kind AND g.resource_id=source AND g.active AND g.permission IN ('use','manage')) END,
 CASE WHEN kind IN ('lan_service','exit') THEN (SELECT jsonb_agg(DISTINCT r.subject_id ORDER BY r.subject_id) FROM workspace_policies p
  JOIN workspace_policy_rules r ON r.policy_id=p.id AND r.action='private_access' AND r.subject_kind='group'
  JOIN workspace_policy_groups g ON g.policy_id=p.id AND g.group_name=r.subject_id AND g.account_id=actor WHERE p.team_id=t.team_id) END)::text
 FROM teams t JOIN team_members member ON member.team_id=t.team_id AND member.account_id=actor AND member.active
 JOIN team_resource_bindings b ON b.team_id=t.team_id AND b.resource_kind=CASE WHEN kind IN ('automatic','lan_service','exit') THEN 'machine' ELSE kind END
  AND b.resource_id=CASE WHEN kind IN ('automatic','lan_service','exit') THEN machine ELSE source END AND b.active
 WHERE t.team_id=team AND t.deleted_at IS NULL
 ) END;
$$;
-- +goose StatementEnd

-- A saved file has a new version, and its groups may be others. With the same version the company changed who is in a group: that
-- renews nothing.
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION paperboat.machine_service_session_renewed(session text) RETURNS boolean
    LANGUAGE plpgsql STABLE
    SET search_path TO 'paperboat', 'pg_catalog'
    SET plan_cache_mode TO 'force_generic_plan'
    AS $$
DECLARE asked text := coalesce(current_setting('paperboat.credential', true), ''); renewed boolean;
BEGIN
 PERFORM set_config('paperboat.credential', coalesce((SELECT login_credential(a.cli_client_session_id) FROM user_machine_access_sessions a WHERE a.id=session), ''), true);
 renewed := EXISTS(SELECT 1 FROM user_machine_access_sessions a
  JOIN cli_client_sessions c ON c.id=a.cli_client_session_id AND c.user_id=a.user_id AND c.state='active' AND c.revoked_at IS NULL
  CROSS JOIN LATERAL (
   SELECT * FROM machine_service_authorities(a.user_id,a.user_machine_id,a.machine_service_port) WHERE a.machine_service_source_kind='automatic'
   UNION ALL
   SELECT * FROM machine_lan_service_authorities(a.user_id,a.user_machine_id,a.machine_service_source_id,a.machine_service_port) WHERE a.machine_service_source_kind='lan_service'
    AND EXISTS(SELECT 1 FROM machine_port_names n WHERE n.id=a.machine_service_source_id AND n.kind<>'subnet')
   UNION ALL
   SELECT * FROM machine_exit_authorities(a.user_id,a.user_machine_id) WHERE a.machine_service_source_kind='exit'
  ) authority
  WHERE a.id=session AND a.state='active' AND a.revoked_at IS NULL
   AND authority.source_kind=a.machine_service_source_kind AND authority.source_id=a.machine_service_source_id
   AND authority.source_generation=a.machine_service_source_generation AND authority.team_id=a.team_id
   AND CASE WHEN a.team_id IS NOT NULL THEN (SELECT f.was - 4 - 3 = f.is_now - 4 - 3 AND f.was -> 3 IS DISTINCT FROM f.is_now -> 3
    FROM (SELECT a.machine_service_team_fence::jsonb AS was,
     machine_service_team_fence(a.user_id,a.user_machine_id,a.machine_service_source_kind,a.machine_service_source_id,a.team_id)::jsonb AS is_now) f) END);
 PERFORM set_config('paperboat.credential', asked, true);
 RETURN renewed;
END $$;
-- +goose StatementEnd
