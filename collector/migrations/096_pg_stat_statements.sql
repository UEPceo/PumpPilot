-- Query-level observability for DB-load diagnosis (2026-12-16: load 5+ on
-- 4 vCPU with no per-query attribution). Requires pg_stat_statements in
-- shared_preload_libraries (deployment/docker-compose.yml postgres command);
-- creating the extension before the preload restart is harmless, the view
-- only becomes readable after PostgreSQL restarts with the library loaded.
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
