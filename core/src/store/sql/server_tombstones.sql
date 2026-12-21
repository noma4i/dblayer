WITH server_tombstone AS (
    SELECT t.* FROM tombstone t
    WHERE NOT EXISTS (
        SELECT 1 FROM op_effect e JOIN op owner ON owner.seq = e.seq
        WHERE e.model = t.model AND e.row_id = t.id AND e.kind = 'destroy'
          AND owner.status IN ('pending', 'sending', 'failed', 'unconfirmed')
    )
)
