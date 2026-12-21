-- Only extend the verified greenfield ledger. Historical calls retain NULL:
-- neither current prices nor today's model settings describe old requests.
ALTER TABLE llm_calls ADD COLUMN estimated_cost_cny REAL CHECK (estimated_cost_cny >= 0);
ALTER TABLE llm_calls ADD COLUMN cache_read_reported INTEGER CHECK (cache_read_reported IN (0,1));
ALTER TABLE llm_calls ADD COLUMN cache_long_write_tokens INTEGER CHECK (cache_long_write_tokens >= 0);
ALTER TABLE llm_calls ADD COLUMN stream_duration_us INTEGER CHECK (stream_duration_us > 0);
ALTER TABLE llm_calls ADD COLUMN conversation INTEGER CHECK (conversation IN (0,1));
ALTER TABLE llm_calls ADD COLUMN context_window INTEGER CHECK (context_window > 0);
