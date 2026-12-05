-- Run as the continuity database owner: psql -v ledger_schema=... -v ledger_reader=... -f this.sql
BEGIN;
SELECT format($ddl$
CREATE OR REPLACE VIEW %1$I.collector_ack_prune AS
SELECT s.wiki,
       least(s.tx,
           (SELECT min(j.start_time) FROM %1$I.policy2_frontier_rc_job j WHERE j.wiki=s.wiki),
           (SELECT min(g.start_time) FROM %1$I.policy2_collector_open_gap g WHERE g.wiki=s.wiki),
           (SELECT min(CASE WHEN f.frontier=s.tx AND f.query_start=s.scope_start
                                     AND f.query_end=s.tx AND f.batch_id IS NULL
                            THEN f.frontier ELSE least(f.frontier, f.query_start) END)
              FROM %1$I.reconciliation_fences f WHERE f.wiki=s.wiki)
       ) AS safe_before,
       src.identity AS source_identity,
       ARRAY[k.instance_id,k.cluster_id,k.topic_id,k.topic_name] AS kafka_identity,
       (SELECT jsonb_object_agg(c.partition,c.next_offset)
          FROM %1$I.policy2_kafka_checkpoints c WHERE c.wiki=s.wiki) AS offsets,
       ARRAY(SELECT e.ack_id FROM %1$I.policy2_collector_ack_epochs e WHERE e.wiki=s.wiki)
         AS pinned
FROM %1$I.state s
JOIN %1$I.policy2_collector_source src USING(wiki)
JOIN %1$I.policy2_kafka_streams k USING(wiki)
JOIN %1$I.policy2_collector_ack ack USING(wiki)
WHERE ack.imported_at >= statement_timestamp() - interval '120 seconds'
  AND NOT EXISTS (SELECT 1 FROM %1$I.conflicts WHERE wiki=s.wiki)
  AND NOT EXISTS (SELECT 1 FROM %1$I.policy2_issues WHERE wiki=s.wiki)
  AND NOT EXISTS (SELECT 1 FROM %1$I.policy2_legacy_evidence WHERE wiki=s.wiki);
$ddl$, :'ledger_schema') \gexec
REVOKE ALL ON :"ledger_schema".collector_ack_prune FROM PUBLIC;
GRANT SELECT ON :"ledger_schema".collector_ack_prune TO :"ledger_reader";
COMMIT;
