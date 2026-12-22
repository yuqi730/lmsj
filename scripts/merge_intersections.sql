-- Run with psql after a successful snapshot. Use a fresh target for each run.
\set ON_ERROR_STOP on
\if :{?source_schema}
\else
  \set source_schema public
\endif
\if :{?source_table}
\else
  \set source_table overlay
\endif
\if :{?target_schema}
\else
  \set target_schema :source_schema
\endif
\if :{?target_table}
\else
  \set target_table overlay_intersections
\endif
\if :{?low_memory}
\else
  \set low_memory false
\endif

BEGIN;
-- Keep the fragments intact. The source table must represent one completed
-- snapshot with one split policy. Empty and non-intersection rows stay there.
CREATE TABLE :"target_schema".:"target_table" AS
WITH merged AS (
    SELECT source_pair_id, left_id, right_id,
           min(result_id) AS sample_id, count(*) AS fragment_count,
\if :low_memory
           ST_MemUnion(geom) AS geom
\else
           ST_Union(geom) AS geom
\endif
    FROM :"source_schema".:"source_table"
    WHERE operation = 'intersection'
      AND source_pair_id IS NOT NULL
      AND NOT ST_IsEmpty(geom)
    GROUP BY source_pair_id, left_id, right_id
)
SELECT m.source_pair_id, m.left_id, m.right_id, f.left_attrs, f.right_attrs,
       m.fragment_count, m.geom
FROM merged m
JOIN :"source_schema".:"source_table" f ON f.result_id = m.sample_id;

ALTER TABLE :"target_schema".:"target_table" ADD PRIMARY KEY (source_pair_id);
CREATE INDEX ON :"target_schema".:"target_table" USING gist (geom);
COMMIT;

SELECT current_database() AS database_name,
       format('%I.%I', :'target_schema', :'target_table') AS result_table;
