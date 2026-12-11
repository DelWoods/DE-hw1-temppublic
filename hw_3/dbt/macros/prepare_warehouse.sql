{#
  on-run-start: everything HW3 adds to the HW2 warehouse besides the dbt models
    * schemas mart (dbt models) and meta (already exists in HW2: meta.load_log)
    * meta.mart_build_log - one row per build of the aggregate mart (progress of the increment)
    * read-only login role for Grafana; SELECT on the marts is granted by the dbt `grants` config
  Idempotent: safe to run on every dbt invocation.
#}
{% macro prepare_warehouse() %}
create schema if not exists mart;
create schema if not exists meta;

create table if not exists meta.mart_build_log (
    id                BIGSERIAL PRIMARY KEY,
    as_of             DATE        NOT NULL,     -- state of the input the mart was built for
    mode              TEXT        NOT NULL,     -- initial / incremental / full_refresh
    groups_rebuilt    INTEGER     NOT NULL,     -- (hour, platform) rows recomputed by this build
    groups_total      INTEGER     NOT NULL,
    messages_total    BIGINT      NOT NULL,
    toxic_total       BIGINT      NOT NULL,
    dbt_invocation_id TEXT        NOT NULL,
    built_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

do $$
begin
    if not exists (select 1 from pg_roles where rolname = '{{ env_var("GRAFANA_DB_USER") }}') then
        create role "{{ env_var('GRAFANA_DB_USER') }}" login;
    end if;
end $$;
alter role "{{ env_var('GRAFANA_DB_USER') }}" password '{{ env_var("GRAFANA_DB_PASSWORD") }}';
grant connect on database {{ target.dbname }} to "{{ env_var('GRAFANA_DB_USER') }}";
grant usage on schema mart to "{{ env_var('GRAFANA_DB_USER') }}";
{% endmacro %}
