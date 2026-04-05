/*
This model transforms raw player history data from the FPL API into a clean, structured format.
It extracts player performance metrics for each fixture, including points scored,
goals, assists, and other key statistics. The data is unnested from JSON format
and cast to appropriate data types for analysis. */

{{
    config(
        materialized='view',
        tags=['staging']
    )
}}

WITH source AS (
    SELECT *
    FROM {{ source('fpl_raw', 'raw_element_summary') }}
),

flattened AS (
    SELECT
        CAST(JSON_VALUE(f, '$.element')                      AS INT64)     AS player_id,
        CAST(JSON_VALUE(f, '$.round')                        AS INT64)     AS gameweek_id,
        CAST(JSON_VALUE(f, '$.fixture')                      AS INT64)     AS fixture_id,
        CAST(JSON_VALUE(f, '$.opponent_team')                AS INT64)     AS opponent_team_id,
        CAST(JSON_VALUE(f, '$.total_points')                 AS INT64)     AS total_points,
        CAST(JSON_VALUE(f, '$.was_home')                     AS BOOL)      AS was_home,
        CAST(JSON_VALUE(f, '$.kickoff_time')                 AS TIMESTAMP) AS kickoff_at,
        CAST(JSON_VALUE(f, '$.team_h_score')                 AS INT64)     AS team_h_score,
        CAST(JSON_VALUE(f, '$.team_a_score')                 AS INT64)     AS team_a_score,
        CAST(JSON_VALUE(f, '$.minutes')                      AS INT64)     AS minutes_played,
        CAST(JSON_VALUE(f, '$.goals_scored')                 AS INT64)     AS goals_scored,
        CAST(JSON_VALUE(f, '$.assists')                      AS INT64)     AS assists,
        CAST(JSON_VALUE(f, '$.clean_sheets')                 AS INT64)     AS clean_sheets,
        CAST(JSON_VALUE(f, '$.goals_conceded')               AS INT64)     AS goals_conceded,
        CAST(JSON_VALUE(f, '$.own_goals')                    AS INT64)     AS own_goals,
        CAST(JSON_VALUE(f, '$.penalties_saved')              AS INT64)     AS penalties_saved,
        CAST(JSON_VALUE(f, '$.penalties_missed')             AS INT64)     AS penalties_missed,
        CAST(JSON_VALUE(f, '$.yellow_cards')                 AS INT64)     AS yellow_cards,
        CAST(JSON_VALUE(f, '$.red_cards')                    AS INT64)     AS red_cards,
        CAST(JSON_VALUE(f, '$.saves')                        AS INT64)     AS saves,
        CAST(JSON_VALUE(f, '$.bonus')                        AS INT64)     AS bonus,
        CAST(JSON_VALUE(f, '$.bps')                          AS INT64)     AS bps,
        CAST(JSON_VALUE(f, '$.influence')                    AS FLOAT64)   AS influence,
        CAST(JSON_VALUE(f, '$.creativity')                   AS FLOAT64)   AS creativity,
        CAST(JSON_VALUE(f, '$.threat')                       AS FLOAT64)   AS threat,
        CAST(JSON_VALUE(f, '$.ict_index')                    AS FLOAT64)   AS ict_index,
        CAST(JSON_VALUE(f, '$.transfers_in')                 AS INT64)     AS transfers_in,
        CAST(JSON_VALUE(f, '$.transfers_out')                AS INT64)     AS transfers_out,
        CAST(JSON_VALUE(f, '$.transfers_balance')            AS INT64)     AS transfers_balance,
        CAST(JSON_VALUE(f, '$.selected')                     AS INT64)     AS selected,
        CAST(JSON_VALUE(f, '$.expected_goals')               AS FLOAT64)   AS expected_goals,
        CAST(JSON_VALUE(f, '$.expected_assists')             AS FLOAT64)   AS expected_assists,
        CAST(JSON_VALUE(f, '$.expected_goal_involvements')   AS FLOAT64)   AS expected_goal_involvements,
        CAST(JSON_VALUE(f, '$.expected_goals_conceded')      AS FLOAT64)   AS expected_goals_conceded,
        CAST(JSON_VALUE(f, '$.value')                        AS FLOAT64) / 10 AS value,
        ingestion_timestamp                                                AS ingestion_at

    FROM source
    CROSS JOIN UNNEST(JSON_QUERY_ARRAY(data, '$.history')) AS f
),

deduped AS (
    SELECT *
    FROM flattened
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY player_id, gameweek_id, fixture_id ORDER BY ingestion_at DESC
    ) = 1
),

final AS (
    SELECT *
    FROM deduped
)

SELECT *
FROM final
