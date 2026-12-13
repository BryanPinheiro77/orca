import { OrchestrationError } from '../orchestration-error'
import type { RpcContext } from '../../rpc/core'
import { randomUUID } from 'node:crypto'
import {
  pipelineSchema,
  type PipelineDefinition
} from '../../../../shared/pipelines/pipeline-schema'
import type { OrchestrationDb } from '../db/orchestration-db'

export type PipelineRunRow = {
  run_id: string
  pipeline_id: string
  source: 'repo' | 'user'
  def_hash: string
  def_snapshot: string
  trigger: string
  status: 'running' | 'completed' | 'failed' | 'cancelling' | 'cancelled'
  spend_usd: number | null
  repo_id: string
  worktree_id: string
  created_at: string
  updated_at: string
}

export type PipelineStageRow = {
  pipeline_run_id: string
  stage_id: string
  attempt: number
  task_id: string
  kind: 'agent' | 'command'
  status: 'pending' | 'starting' | 'running' | 'completed' | 'failed' | 'cancelled'
  started_at: string | null
  ended_at: string | null
  result: string | null
}

export function getPipelineRun(db: OrchestrationDb, runId: string): PipelineRunRow {
  const row = db.db.prepare('SELECT * FROM pipeline_runs WHERE run_id = ?').get(runId)
  if (!row) {
    throw new OrchestrationError('run_not_found', `Pipeline Run not found: ${runId}`)
  }
  // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: the v57 pipeline_runs schema owns every projected column and its constraints.
  return row as PipelineRunRow
}

export function listPipelineRuns(
  db: OrchestrationDb,
  repoId?: string
): Omit<PipelineRunRow, 'def_snapshot'>[] {
  // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: this explicit projection is the v57 run row without its snapshot.
  return db.db
    .prepare(`SELECT run_id, pipeline_id, source, def_hash, trigger, status, spend_usd, repo_id, worktree_id, created_at, updated_at FROM pipeline_runs ${repoId ? 'WHERE repo_id = ?' : ''}
    ORDER BY created_at DESC, run_id LIMIT 100`)
    .all(...(repoId ? [repoId] : [])) as Omit<PipelineRunRow, 'def_snapshot'>[]
}

export function pipelineStages(db: OrchestrationDb, runId: string): PipelineStageRow[] {
  // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: the v57 pipeline_stage_runs schema owns every projected column and its constraints.
  return db.db
    .prepare('SELECT * FROM pipeline_stage_runs WHERE pipeline_run_id = ? ORDER BY rowid')
    .all(runId) as PipelineStageRow[]
}

export function createPipelineRun(
  db: OrchestrationDb,
  args: {
    definition: PipelineDefinition
    hash: string
    source: 'repo' | 'user'
    repoId: string
    worktreeId: string
    startAt?: string
    mutation?: RpcContext['orchestrationMutation']
  }
): PipelineRunRow {
  const id = `run_${randomUUID()}`
  const handle = `pipeline:${id}`
  const stages = new Map(args.definition.stages.map((stage) => [stage.id, stage]))
  const tasks = new Map<string, string>()
  const selected = new Set<string>()
  const select = (stageId: string): void => {
    if (selected.has(stageId)) {
      return
    }
    selected.add(stageId)
    for (const stage of stages.values()) {
      if (stage.needs.includes(stageId)) {
        select(stage.id)
      }
    }
  }
  if (args.startAt) {
    select(args.startAt)
  }
  db.db.exec('BEGIN IMMEDIATE')
  try {
    db.insertRunRow(id, {
      objective: args.definition.name,
      coordinatorHandle: handle,
      coordinatorPaneKey: handle
    })
    db.db
      .prepare(`INSERT INTO pipeline_runs
      (run_id, pipeline_id, source, def_hash, def_snapshot, status, repo_id, worktree_id)
      VALUES (?, ?, ?, ?, ?, 'running', ?, ?)`)
      .run(
        id,
        args.definition.id,
        args.source,
        args.hash,
        JSON.stringify(args.definition),
        args.repoId,
        args.worktreeId
      )
    const create = (stageId: string): string => {
      const existing = tasks.get(stageId)
      if (existing) {
        return existing
      }
      const stage = stages.get(stageId)!
      if (stage.type !== 'agent' && stage.type !== 'command') {
        throw new Error('Unsupported pipeline stage')
      }
      const deps = stage.needs.map(create)
      const task = db.createTask({
        runId: id,
        spec: stage.type === 'agent' ? stage.prompt : stage.run,
        taskTitle: stage.name ?? stage.id,
        deps
      })
      tasks.set(stageId, task.id)
      const skipped = Boolean(args.startAt && !selected.has(stageId))
      if (skipped) {
        db.updateTaskStatus(task.id, 'completed', 'Skipped by --start-at')
      }
      db.db
        .prepare(`INSERT INTO pipeline_stage_runs
        (pipeline_run_id, stage_id, task_id, kind, status, ended_at, result)
        VALUES (?, ?, ?, ?, ?, ?, ?)`)
        .run(
          id,
          stageId,
          task.id,
          stage.type,
          skipped ? 'completed' : 'pending',
          skipped ? new Date().toISOString() : null,
          skipped ? '{"skipped":true}' : null
        )
      return task.id
    }
    for (const stage of stages.values()) {
      create(stage.id)
    }
    if (args.mutation) {
      const mutation = args.mutation
      db.db
        .prepare(`INSERT INTO mutation_receipts (caller_fingerprint, request_id, method, payload_hash, state, receipt)
        VALUES (?, ?, ?, ?, 'completed', ?)`)
        .run(
          mutation.callerFingerprint,
          mutation.requestId,
          mutation.method,
          mutation.payloadHash,
          JSON.stringify({ runId: id, status: 'running' })
        )
    }
    db.db.exec('COMMIT')
  } catch (error) {
    db.db.exec('ROLLBACK')
    throw error
  }
  return getPipelineRun(db, id)
}

export function setPipelineStage(
  db: OrchestrationDb,
  stage: PipelineStageRow,
  status: PipelineStageRow['status'],
  result?: unknown
): void {
  const ended = ['completed', 'failed', 'cancelled'].includes(status)
  db.db
    .prepare(`UPDATE pipeline_stage_runs SET status = ?,
    started_at = CASE WHEN ? IN ('starting', 'running') THEN COALESCE(started_at, datetime('now')) ELSE started_at END,
    ended_at = CASE WHEN ? THEN datetime('now') ELSE ended_at END,
    result = COALESCE(?, result) WHERE pipeline_run_id = ? AND stage_id = ? AND attempt = ?`)
    .run(
      status,
      status,
      Number(ended),
      result === undefined ? null : JSON.stringify(result),
      stage.pipeline_run_id,
      stage.stage_id,
      stage.attempt
    )
}

export function setPipelineStatus(
  db: OrchestrationDb,
  runId: string,
  status: PipelineRunRow['status']
): void {
  db.db
    .prepare("UPDATE pipeline_runs SET status = ?, updated_at = datetime('now') WHERE run_id = ?")
    .run(status, runId)
}

export function pipelineStageWorktree(
  db: OrchestrationDb,
  runId: string,
  needs: string[],
  stages: PipelineStageRow[]
): string {
  for (const dependency of needs) {
    const stage = stages.find((candidate) => candidate.stage_id === dependency)
    if (!stage) {
      continue
    }
    const row = db.db
      .prepare(`SELECT worker.worktree_id FROM worker_dispatches worker
        JOIN dispatch_contexts dispatch ON dispatch.id = worker.dispatch_id
        WHERE dispatch.task_id = ? ORDER BY dispatch.rowid DESC LIMIT 1`)
      .get(stage.task_id)
    if (typeof row?.worktree_id === 'string') {
      return row.worktree_id
    }
    const definition = pipelineSchema.parse(JSON.parse(getPipelineRun(db, runId).def_snapshot))
    const parent = definition.stages.find((candidate) => candidate.id === dependency)
    if (parent) {
      return pipelineStageWorktree(db, runId, parent.needs, stages)
    }
  }
  return getPipelineRun(db, runId).worktree_id
}
