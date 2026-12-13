import { createHash } from 'node:crypto'
import type { OrcaRuntimeService } from '../../orca-runtime'
import type { OrchestrationDb } from '../db/orchestration-db'
import type { PipelineDefinition } from '../../../../shared/pipelines/pipeline-schema'
import { startLocalWorker } from '../../rpc/methods/orchestration/worker/start/local-worker-start'
import { assertWorkerStartTaskSpecWithinPromptBudget } from '../../rpc/methods/orchestration/worker/start/admission/worker-start-prompt-budget'
import {
  decideWorkerStartMode,
  readWorkerStartModeSettings
} from '../../rpc/methods/orchestration/structured-workers/orchestration-worker-start-mode'
import { getPipelineRun, pipelineStageWorktree, type PipelineStageRow } from './pipeline-run-store'

export async function startPipelineAgent(
  runtime: OrcaRuntimeService,
  db: OrchestrationDb,
  runId: string,
  stage: PipelineStageRow,
  spec: Extract<PipelineDefinition['stages'][number], { type: 'agent' }>,
  stages: PipelineStageRow[],
  inputs: PipelineDefinition['inputs']
): Promise<void> {
  const task = db.getTask(stage.task_id)!
  const prompt = spec.prompt.replace(
    /\{\{\s*(?:inputs\.([a-zA-Z][a-zA-Z0-9_-]*)|stages\.([a-zA-Z][a-zA-Z0-9_-]*)\.result)\s*\}\}/g,
    (_match, inputId: string | undefined, id: string | undefined) => {
      if (inputId) {
        return String(inputs?.[inputId]?.default ?? '')
      }
      const dependency = stages.find((candidate) => candidate.stage_id === id)
      return dependency ? (db.getTask(dependency.task_id)?.result ?? '') : ''
    }
  )
  await assertWorkerStartTaskSpecWithinPromptBudget(prompt)
  db.db.prepare('UPDATE tasks SET spec = ? WHERE id = ?').run(prompt, task.id)
  const params = {
    from: `pipeline:${runId}`,
    task: task.id,
    agent: spec.agent,
    model: spec.model,
    effort: spec.effort,
    skill: spec.skill,
    account: spec.account,
    pipelinePermission: spec.permission,
    worktree:
      spec.worktree === 'current'
        ? `id:${pipelineStageWorktree(db, runId, spec.needs, stages)}`
        : spec.worktree,
    ...(spec.worktree !== 'current'
      ? { repo: `id:${getPipelineRun(db, runId).repo_id}`, setup: 'skip' as const }
      : {})
  }
  const mutation = {
    callerFingerprint: `pipeline:${runId}`,
    requestId: `${stage.stage_id}:${stage.attempt}`,
    method: 'orchestration.workerStart',
    payloadHash: createHash('sha256').update(JSON.stringify(params)).digest('hex')
  }
  if (db.getMutationReceipt(mutation.callerFingerprint, mutation.requestId)) {
    throw new Error('Worker acceptance exists without a dispatch; refusing to dispatch twice')
  }
  const mode = decideWorkerStartMode({
    params,
    settings: readWorkerStartModeSettings(runtime)
  })
  await startLocalWorker({
    params,
    runtime: runtime,
    db: db,
    bindRun: () => db.getRun(runId)!,
    taskDeps: undefined,
    coordinator: null,
    existingTask: { ...task, spec: prompt },
    orchestrationMutation: mutation,
    mode,
    parentPermission: { agent: spec.agent, mode: spec.permission },
    systemCreator: { kind: 'system', starter: 'owner' },
    systemCoordinatorWorktreeId: getPipelineRun(db, runId).worktree_id
  })
}
