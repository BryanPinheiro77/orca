import type { OrchestrationDb } from '../db/orchestration-db'
import { OrchestrationError } from '../orchestration-error'

export function isPipelineRun(db: OrchestrationDb, runId: string): boolean {
  return Boolean(db.db.prepare('SELECT 1 FROM pipeline_runs WHERE run_id = ?').get(runId))
}

export function refusePipelineMailboxConsumer(db: OrchestrationDb, runId: string): void {
  if (isPipelineRun(db, runId)) {
    throw new OrchestrationError(
      'consumer_fenced',
      `Run ${runId} belongs to its PipelineDriver. Other callers cannot bind, take or acknowledge its mail. Use pipeline status for diagnostics.`,
      { effectsApplied: false }
    )
  }
}
