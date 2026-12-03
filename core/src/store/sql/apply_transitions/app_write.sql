SELECT action_key, cycle_id FROM op WHERE seq = ?1 AND origin_kind = 'api' AND intent_state = 'ready'
