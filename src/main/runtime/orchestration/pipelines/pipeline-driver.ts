import { startPipelineAgent } from './pipeline-agent'
import type { OrcaRuntimeService } from '../../orca-runtime'
import type { OrchestrationDb } from '../db/orchestration-db'
import { pipelineSchema } from '../../../../shared/pipelines/pipeline-schema'
import { stopWorkerAndHelpers } from '../../rpc/methods/orchestration/worker/worker-stop'
import { runPipelineCommand } from './pipeline-command'
import { settleRestartCutStart } from '../workers/turn-stops/awaiting-worker-start-report'
import {
  getPipelineRun,
  pipelineStages,
  setPipelineStage,
  setPipelineStatus,
  pipelineStageWorktree
} from './pipeline-run-store'

const drivers = new WeakMap<OrchestrationDb, PipelineDriver>()

export function pipelineDriver(
  runtime: OrcaRuntimeService,
  db = runtime.getOrchestrationDb()
): PipelineDriver {
  let driver = drivers.get(db)
  if (!driver) {
    driver = new PipelineDriver(runtime, db)
    drivers.set(db, driver)
    void driver.restore(
      db.db
        .prepare("SELECT run_id FROM pipeline_runs WHERE status IN ('running', 'cancelling')")
        .all()
        .map((row) => String(row.run_id))
    )
  }
  return driver
}

export class PipelineDriver {
  private readonly queued = new Set<string>()
  private readonly busy = new Map<string, Promise<void>>()
  private readonly commands = new Map<string, AbortController>()
  private closed = false
  private restoration: Promise<void> | undefined

  constructor(
    private readonly runtime: OrcaRuntimeService,
    private readonly db: OrchestrationDb
  ) {
    db.onClose(() => {
      this.closed = true
      for (const controller of this.commands.values()) {
        controller.abort()
      }
    })
  }

  restore(runIds: string[]): Promise<void> {
    return (this.restoration ??= this.restoreRuns(runIds))
  }

  private async restoreRuns(runIds: string[]): Promise<void> {
    const interrupted = runIds.flatMap((runId) =>
      pipelineStages(this.db, runId).filter(
        (stage) => stage.kind === 'command' && ['starting', 'running'].includes(stage.status)
      )
    )
    await this.runtime.startupWorkerAuthority.wait([], 120_000)
    if (this.closed) {
      return
    }
    for (const runId of runIds) {
      for (const stage of pipelineStages(this.db, runId)) {
        if (stage.kind !== 'agent' || !['starting', 'running'].includes(stage.status)) {
          continue
        }
        const dispatch = this.db.db
          .prepare('SELECT id FROM dispatch_contexts WHERE task_id = ? ORDER BY rowid DESC LIMIT 1')
          .get(stage.task_id)
        if (typeof dispatch?.id === 'string') {
          settleRestartCutStart(this.db, dispatch.id, this.runtime)
        }
      }
      for (const stage of interrupted.filter((stage) => stage.pipeline_run_id === runId)) {
        const task = this.db.getTask(stage.task_id)!
        if (task.status === 'completed' || task.status === 'failed') {
          setPipelineStage(this.db, stage, task.status, { result: task.result })
        } else {
          this.db.updateTaskStatus(stage.task_id, 'failed', 'interrupted')
          setPipelineStage(this.db, stage, 'failed', { reason: 'interrupted' })
        }
      }
      this.wake(runId)
    }
  }

  wake(runId: string): Promise<void> {
    if (this.closed) {
      return Promise.resolve()
    }
    this.queued.add(runId)
    const busy = this.busy.get(runId)
    if (busy) {
      return busy
    }
    const work = Promise.resolve()
      .then(async () => {
        await this.restoration
        while (!this.closed && this.queued.delete(runId)) {
          await this.advance(runId)
        }
      })
      .catch((error) => {
        console.warn('[pipelines] Run reconciliation failed', runId, error)
        if (!this.closed) {
          const message = error instanceof Error ? error.message : String(error)
          for (const stage of pipelineStages(this.db, runId)) {
            if (stage.status !== 'starting') {
              continue
            }
            if (this.db.getTask(stage.task_id)?.status === 'ready') {
              this.db.updateTaskStatus(stage.task_id, 'failed', message)
            }
            setPipelineStage(this.db, stage, 'failed', { error: message })
          }
          setPipelineStatus(this.db, runId, 'failed')
        }
      })
      .finally(() => this.busy.delete(runId))
    this.busy.set(runId, work)
    return work
  }

  async cancel(runId: string): Promise<void> {
    const run = getPipelineRun(this.db, runId)
    if (['completed', 'cancelled'].includes(run.status)) {
      return
    }
    setPipelineStatus(this.db, runId, 'cancelling')
    this.commands.get(runId)?.abort()
    await this.busy.get(runId)
    await this.cancelActive(runId)
  }

  private async cancelActive(runId: string): Promise<void> {
    const active = this.db.db
      .prepare(
        "SELECT dispatch.id FROM dispatch_contexts dispatch JOIN worker_dispatches worker ON worker.dispatch_id = dispatch.id WHERE dispatch.run_id = ? AND dispatch.status IN ('pending', 'dispatched')"
      )
      .all(runId)
    for (const row of active) {
      const dispatchId = String(row.id)
      const receipt = await stopWorkerAndHelpers(this.runtime, dispatchId, undefined)
      if (!receipt.alreadySettled && receipt.state !== 'stopped') {
        throw new Error(`Worker stop is unconfirmed: ${dispatchId}`)
      }
    }
    for (const stage of pipelineStages(this.db, runId)) {
      if (['completed', 'failed', 'cancelled'].includes(stage.status)) {
        continue
      }
      const task = this.db.getTask(stage.task_id)
      if (task?.status === 'completed') {
        setPipelineStage(this.db, stage, 'completed', { result: task.result })
        continue
      }
      this.db.updateTaskStatus(stage.task_id, 'cancelled', 'cancelled')
      setPipelineStage(this.db, stage, 'cancelled', { reason: 'cancelled' })
    }
    setPipelineStatus(this.db, runId, 'cancelled')
  }

  private async advance(runId: string): Promise<void> {
    let run = getPipelineRun(this.db, runId)
    if (run.status === 'cancelling') {
      return this.cancelActive(runId)
    }
    if (run.status !== 'running') {
      return
    }
    const definition = pipelineSchema.parse(JSON.parse(run.def_snapshot))
    let stages = pipelineStages(this.db, runId)
    for (const stage of stages) {
      const task = this.db.getTask(stage.task_id)!
      if (['starting', 'running'].includes(stage.status)) {
        if (task.status === 'completed' || task.status === 'failed') {
          setPipelineStage(this.db, stage, task.status, { result: task.result })
        }
      }
    }
    const mail = this.db.getUnreadRunMailbox(runId, 100, ['worker_done'])
    if (mail.length) {
      this.db.markAsRead(
        mail.map((message) => message.id),
        { kind: 'orca' }
      )
      if (mail.length === 100) {
        this.queued.add(runId)
      }
    }
    stages = pipelineStages(this.db, runId)
    if (stages.some((stage) => stage.status === 'failed')) {
      setPipelineStatus(this.db, runId, 'failed')
      return
    }
    if (stages.every((stage) => stage.status === 'completed')) {
      setPipelineStatus(this.db, runId, 'completed')
      return
    }
    for (const stage of stages) {
      if (!['pending', 'starting'].includes(stage.status)) {
        continue
      }
      const task = this.db.getTask(stage.task_id)!
      const dispatch = this.db.db
        .prepare('SELECT id FROM dispatch_contexts WHERE task_id = ? ORDER BY rowid DESC LIMIT 1')
        .get(stage.task_id)
      if (dispatch) {
        setPipelineStage(this.db, stage, 'running')
        continue
      }
      if (task.status !== 'ready') {
        continue
      }
      const spec = definition.stages.find((candidate) => candidate.id === stage.stage_id)!
      setPipelineStage(this.db, stage, 'starting')
      if (spec.type === 'agent') {
        await startPipelineAgent(
          this.runtime,
          this.db,
          runId,
          stage,
          spec,
          stages,
          definition.inputs
        )
        if (!this.closed) {
          setPipelineStage(this.db, stage, 'running')
        }
      } else if (spec.type === 'command') {
        this.db.createDispatchContext({
          taskId: stage.task_id,
          assigneeHandle: `pipeline-command:${runId}:${stage.stage_id}`,
          creator: { kind: 'system', starter: 'owner' },
          maxDepth: 1
        })
        const controller = new AbortController()
        this.commands.set(runId, controller)
        setPipelineStage(this.db, stage, 'running')
        try {
          const outcome = await runPipelineCommand(
            this.runtime,
            pipelineStageWorktree(this.db, runId, spec.needs, stages),
            spec,
            controller.signal
          )
          if (this.closed) {
            return
          }
          run = getPipelineRun(this.db, runId)
          if (run.status === 'cancelling') {
            return
          }
          const status = outcome.code === 0 && !outcome.timedOut ? 'completed' : 'failed'
          this.db.updateTaskStatus(stage.task_id, status, JSON.stringify(outcome))
          setPipelineStage(this.db, stage, status, outcome)
        } catch (error) {
          if (this.closed || getPipelineRun(this.db, runId).status === 'cancelling') {
            return
          }
          const message = error instanceof Error ? error.message : String(error)
          this.db.updateTaskStatus(stage.task_id, 'failed', message)
          setPipelineStage(this.db, stage, 'failed', { error: message })
        } finally {
          this.commands.delete(runId)
        }
      }
      if (!this.closed) {
        this.queued.add(runId)
      }
      return
    }
  }
}
