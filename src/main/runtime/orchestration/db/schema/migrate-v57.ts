import type { OrchestrationDb } from '../orchestration-db'

export function migrateV57(this: OrchestrationDb, current: number): void {
  if (current >= 57) {
    return
  }
  const schema = this.db
    .prepare("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'tasks'")
    .get()?.sql
  if (typeof schema === 'string' && !schema.includes("'cancelled'")) {
    const objects = this.db
      .prepare(
        "SELECT sql FROM sqlite_master WHERE tbl_name = 'tasks' AND type IN ('index', 'trigger') AND sql IS NOT NULL"
      )
      .all()
    const legacyAlter = this.db.pragma('legacy_alter_table', { simple: true })
    this.db.pragma('legacy_alter_table = ON')
    try {
      this.db.exec(
        schema
          .replace(/^CREATE TABLE\s+[^()]+\(/i, 'CREATE TABLE tasks_pipeline_v57 (')
          .replace("'blocked'", "'blocked', 'cancelled'")
      )
      this.db.exec(
        'INSERT INTO tasks_pipeline_v57 SELECT * FROM tasks; DROP TABLE tasks; ALTER TABLE tasks_pipeline_v57 RENAME TO tasks'
      )
      for (const object of objects) {
        if (typeof object.sql === 'string') {
          this.db.exec(object.sql)
        }
      }
    } finally {
      this.db.pragma(`legacy_alter_table = ${legacyAlter ? 'ON' : 'OFF'}`)
    }
  }
  this.db.exec(`
    CREATE TABLE IF NOT EXISTS pipeline_runs (
      run_id TEXT PRIMARY KEY REFERENCES runs(id),
      pipeline_id TEXT NOT NULL,
      source TEXT NOT NULL CHECK (source IN ('repo', 'user')),
      def_hash TEXT NOT NULL,
      def_snapshot TEXT NOT NULL CHECK (json_valid(def_snapshot)),
      trigger TEXT NOT NULL DEFAULT 'manual',
      status TEXT NOT NULL CHECK (status IN ('running', 'completed', 'failed', 'cancelling', 'cancelled')),
      spend_usd REAL,
      repo_id TEXT NOT NULL,
      worktree_id TEXT NOT NULL,
      created_at TEXT NOT NULL DEFAULT (datetime('now')),
      updated_at TEXT NOT NULL DEFAULT (datetime('now'))
    );
    CREATE INDEX IF NOT EXISTS idx_pipeline_runs_status ON pipeline_runs(status);
    CREATE TABLE IF NOT EXISTS pipeline_stage_runs (
      pipeline_run_id TEXT NOT NULL REFERENCES pipeline_runs(run_id),
      stage_id TEXT NOT NULL,
      attempt INTEGER NOT NULL DEFAULT 1,
      task_id TEXT NOT NULL UNIQUE REFERENCES tasks(id),
      kind TEXT NOT NULL CHECK (kind IN ('agent', 'command')),
      status TEXT NOT NULL CHECK (status IN ('pending', 'starting', 'running', 'completed', 'failed', 'cancelled')),
      started_at TEXT,
      ended_at TEXT,
      result TEXT CHECK (result IS NULL OR json_valid(result)),
      PRIMARY KEY (pipeline_run_id, stage_id, attempt)
    );
    CREATE INDEX IF NOT EXISTS idx_pipeline_stage_runs_run ON pipeline_stage_runs(pipeline_run_id);
    CREATE INDEX IF NOT EXISTS idx_pipeline_stage_runs_status ON pipeline_stage_runs(status);
  `)
}
