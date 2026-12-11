{#
  as_of of the latest mart build (last row of meta.mart_build_log) or none.
  The latest build, not max(as_of): a --full-refresh for an earlier day resets the state.
  Refuses to move as_of backwards without --full-refresh: the incremental refresh only adds
  changes after the previous as_of and cannot "un-apply" them.
  Called by both marts, so a refused run changes neither of them.
#}
{% macro prev_as_of_guarded() %}
    {% if not execute or flags.FULL_REFRESH %}
        {{ return(none) }}
    {% endif %}
    {% set res = run_query("select as_of::text from meta.mart_build_log order by id desc limit 1") %}
    {% set prev = res.columns[0].values()[0] %}
    {% if prev is not none and var('as_of') | string < prev %}
        {{ exceptions.raise_compiler_error(
            "as_of " ~ var('as_of') ~ " is earlier than the last build (" ~ prev ~ "). "
            ~ "Run with --full-refresh to rebuild the marts for an earlier state.") }}
    {% endif %}
    {{ return(prev) }}
{% endmacro %}
