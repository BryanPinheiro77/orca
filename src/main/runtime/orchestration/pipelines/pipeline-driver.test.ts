import { Store } from '../../../persistence/loading-store/store'
import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { afterEach, expect, it, vi } from 'vitest'
import { createOrchestrationRpcHarness } from '../../rpc/methods/orchestration/rpc-test-harness'
import {
  createPipelineRun,
  getPipelineRun,
  pipelineStages,
  setPipelineStage
} from './pipeline-run-store'
import { pipelineDriver } from './pipeline-driver'
import { runManualPipeline } from './manual-pipeline'
import { validatePipeline } from '../../../../shared/pipelines/validate-pipeline'
import { withPipelineApproved } from '../../../../shared/pipelines/pipeline-trust'
import { pipelineSchema } from '../../../../shared/pipelines/pipeline-schema'

const harness = createOrchestrationRpcHarness()
const directories: string[] = []
afterEach(async () => {
  harness.cleanup()
  vi.restoreAllMocks()
  for (const directory of directories.splice(0)) {
    await rm(directory, { recursive: true, force: true })
  }
})

const definition = pipelineSchema.parse({
  version: 1,
  id: 'proof',
  name: 'Proof',
  stages: [
    {
      id: 'agent',
      type: 'agent',
      needs: [],
      agent: 'claude',
      model: 'sonnet',
      effort: 'high',
      permission: 'ask',
      worktree: 'current',
      prompt: 'Report completion'
    },
    { id: 'command', type: 'command', needs: ['agent'], run: 'echo done', timeoutMin: 1 }
  ]
})

async function directory(): Promise<string> {
  const path = await mkdtemp(join(tmpdir(), 'orca-pipeline-invariant-'))
  directories.push(path)
  return path
}

it('refuses a repository file changed after approval, including a trailing byte change', async () => {
  const root = await directory()
  const repo = {
    id: 'proof-repo',
    path: root,
    displayName: 'Proof',
    badgeColor: '',
    addedAt: 0,
    kind: 'folder' as const
  }
  const source =
    'version: 1\nid: proof\nname: Proof\nstages:\n  - id: command\n    type: command\n    needs: []\n    run: echo safe\n    timeoutMin: 1\n'
  await mkdir(join(root, '.orca/pipelines'), { recursive: true })
  await writeFile(join(root, '.orca/pipelines/proof.yaml'), source)
  const validated = validatePipeline(source)
  if (!validated.valid) {
    throw new Error(JSON.stringify(validated.diagnostics))
  }
  const trust = withPipelineApproved({}, repo.id, 'proof', validated.hash, false)
  const store = new Store({
    serializedState: JSON.stringify({
      settings: {},
      ui: { trustedOrcaHooks: trust },
      repos: [repo]
    }),
    initializeHomeWorkspace: false
  })
  const { runtime, db } = harness.setup(false, store)
  await expect(
    runManualPipeline(runtime, {
      id: 'proof',
      repo: 'id:proof-repo',
      worktree: `path:${root}`,
      dryRun: true
    })
  ).resolves.toMatchObject({ approved: true, dryRun: true })
  await writeFile(join(root, '.orca/pipelines/proof.yaml'), `${source}\n`)
  await expect(
    runManualPipeline(runtime, { id: 'proof', repo: 'id:proof-repo', worktree: `path:${root}` })
  ).rejects.toMatchObject({ code: 'invalid_argument', data: { effectsApplied: false } })
  expect(db.db.prepare('SELECT run_id FROM pipeline_runs').all()).toEqual([])
})

it('migrates a v55 database without losing existing Run, Task or message data', async () => {
  const root = await directory()
  const { db } = harness.setup(true, null, join(root, 'orchestration.db'))
  const run = db.createRun({
    objective: 'retained',
    coordinatorHandle: null,
    coordinatorPaneKey: null
  })
  const task = db.createTask({ runId: run.id, spec: 'retained work' })
  const mail = db.insertMessage({
    runId: run.id,
    from: 'term_old',
    to: `run:${run.id}`,
    type: 'status',
    subject: 'retained',
    body: 'keep this message'
  })
  db.db.exec(
    'DROP TABLE pipeline_stage_runs; DROP TABLE pipeline_runs; ALTER TABLE worker_terminal_resources DROP COLUMN process_boot_id; PRAGMA user_version = 55'
  )
  db.db.pragma('legacy_alter_table = ON')
  db.db.exec(`CREATE TABLE tasks_before_pipeline (
    id TEXT PRIMARY KEY, run_id TEXT NOT NULL, parent_id TEXT,
    created_by_terminal_handle TEXT, created_by_pane_key TEXT,
    created_by_process_incarnation TEXT, created_by_run_generation INTEGER,
    task_title TEXT, display_name TEXT, spec TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('pending', 'ready', 'dispatched', 'completed', 'failed', 'blocked')),
    deps TEXT NOT NULL, result TEXT, created_at TEXT NOT NULL DEFAULT (datetime('now')), completed_at TEXT
  );
  INSERT INTO tasks_before_pipeline SELECT * FROM tasks;
  DROP TABLE tasks;
  ALTER TABLE tasks_before_pipeline RENAME TO tasks;`)
  db.db.pragma('legacy_alter_table = OFF')
  const reopened = harness.reopenDatabase()
  expect(reopened.getTask(task.id)).toMatchObject({
    run_id: run.id,
    spec: 'retained work',
    status: 'ready'
  })
  expect(reopened.getMessageById(mail.id)).toMatchObject({ body: 'keep this message', read: 0 })
  reopened.updateTaskStatus(task.id, 'cancelled', 'cancelled')
  expect(reopened.getTask(task.id)).toMatchObject({ status: 'cancelled', result: 'cancelled' })
  const pipeline = createPipelineRun(reopened, {
    definition,
    hash: 'snapshot-hash',
    source: 'user',
    repoId: 'proof-repo',
    worktreeId: 'folder:proof'
  })
  expect(pipelineStages(reopened, pipeline.run_id).map((stage) => stage.kind)).toEqual([
    'agent',
    'command'
  ])
})

it('resumes an accepted start after a crash without creating a second Dispatch', async () => {
  const root = await directory()
  const { db, runtime } = harness.setup(false, null, join(root, 'orchestration.db'))
  const run = createPipelineRun(db, {
    definition,
    hash: 'snapshot-hash',
    source: 'user',
    repoId: 'proof-repo',
    worktreeId: 'folder:proof'
  })
  const stage = pipelineStages(db, run.run_id)[0]
  setPipelineStage(db, stage, 'starting')
  const started = db.createStartingWorkerDispatch({
    creator: { kind: 'system', starter: 'owner' },
    maxDepth: 2,
    taskId: stage.task_id,
    taskRunId: run.run_id,
    startOptions: { agent: 'claude' },
    runtimeEpoch: 'before-crash',
    mutationReceipt: {
      callerFingerprint: `pipeline:${run.run_id}`,
      requestId: 'agent:1',
      method: 'orchestration.workerStart',
      payloadHash: 'accepted-start'
    }
  })
  const reopened = harness.reopenDatabase()
  const driver = pipelineDriver(runtime, reopened)
  await driver.restore([run.run_id])
  await driver.wake(run.run_id)
  await driver.wake(run.run_id)
  expect(
    reopened.db.prepare('SELECT id FROM dispatch_contexts WHERE task_id = ?').all(stage.task_id)
  ).toEqual([{ id: started.dispatch.id }])
  expect(pipelineStages(reopened, run.run_id).map((row) => row.status)).toEqual([
    'failed',
    'pending'
  ])
  expect(reopened.getWorkerDispatch(started.dispatch.id)?.state).toBe('failed')
  expect(getPipelineRun(reopened, run.run_id).def_snapshot).toBe(JSON.stringify(definition))
})

it('fences another terminal from binding, taking or acknowledging pipeline Run mail without effects', async () => {
  const { db, ctx } = harness.setup(false)
  const run = createPipelineRun(db, {
    definition,
    hash: 'snapshot-hash',
    source: 'user',
    repoId: 'proof-repo',
    worktreeId: 'folder:proof'
  })
  const mail = db.insertMessage({
    runId: run.run_id,
    from: 'term_worker',
    to: `run:${run.run_id}`,
    type: 'status',
    subject: 'completion',
    body: 'not consumed'
  })
  await expect(
    harness.call('orchestration.runUse', { id: run.run_id, from: 'term_coord' }, ctx)
  ).rejects.toMatchObject({ code: 'consumer_fenced' })
  await expect(
    harness.call('orchestration.check', { terminal: 'term_coord', run: run.run_id }, ctx)
  ).rejects.toMatchObject({ code: 'consumer_fenced' })
  expect(await harness.call('orchestration.inbox', { run: run.run_id }, ctx)).toMatchObject({
    messages: [{ body: 'not consumed', read: 0 }]
  })
  expect(() =>
    db.takeRunDelivery({
      runId: run.run_id,
      consumerGeneration: 1,
      taker: { kind: 'terminal', handle: 'term_coord' }
    })
  ).toThrow('belongs to its PipelineDriver')
  expect(() =>
    db.acknowledgeRunDelivery({
      runId: run.run_id,
      consumerGeneration: 1,
      deliveryId: 'other-delivery',
      taker: { kind: 'terminal', handle: 'term_coord' }
    })
  ).toThrow('belongs to its PipelineDriver')
  expect(db.getRun(run.run_id)).toMatchObject({
    consumer_generation: 1,
    coordinator_handle: `pipeline:${run.run_id}`
  })
  expect(db.getMessageById(mail.id)).toMatchObject({ read: 0, delivered_at: null })
  expect(db.getRunMailboxHistory(run.run_id).map((message) => message.body)).toEqual([
    'not consumed'
  ])
})

it('fails an interrupted command after reopening instead of executing it again', async () => {
  const root = await directory()
  const { db, runtime } = harness.setup(false, null, join(root, 'orchestration.db'))
  const run = createPipelineRun(db, {
    definition: {
      ...definition,
      stages: [
        { id: 'command', type: 'command', needs: [], run: 'echo should-not-repeat', timeoutMin: 1 }
      ]
    },
    hash: 'snapshot-hash',
    source: 'user',
    repoId: 'proof-repo',
    worktreeId: 'folder:proof'
  })
  const stage = pipelineStages(db, run.run_id)[0]
  setPipelineStage(db, stage, 'running')
  db.createDispatchContext({
    taskId: stage.task_id,
    assigneeHandle: 'pipeline-command:interrupted',
    creator: { kind: 'system' },
    maxDepth: 1
  })
  const reopened = harness.reopenDatabase()
  const driver = pipelineDriver(runtime, reopened)
  await driver.restore([run.run_id])
  await driver.wake(run.run_id)
  expect(getPipelineRun(reopened, run.run_id).status).toBe('failed')
  expect(reopened.getTask(stage.task_id)).toMatchObject({ status: 'failed', result: 'interrupted' })
  expect(pipelineStages(reopened, run.run_id)[0]).toMatchObject({
    status: 'failed',
    result: '{"reason":"interrupted"}'
  })
})

it('keeps committed command success when restart interrupts its stage projection', async () => {
  const root = await directory()
  const { db, runtime } = harness.setup(false, null, join(root, 'orchestration.db'))
  const run = createPipelineRun(db, {
    definition: {
      ...definition,
      stages: [{ id: 'command', type: 'command', needs: [], run: 'echo done', timeoutMin: 1 }]
    },
    hash: 'snapshot-hash',
    source: 'user',
    repoId: 'proof-repo',
    worktreeId: 'folder:proof'
  })
  const stage = pipelineStages(db, run.run_id)[0]
  setPipelineStage(db, stage, 'running')
  db.createDispatchContext({
    taskId: stage.task_id,
    assigneeHandle: 'pipeline-command:completed',
    creator: { kind: 'system' },
    maxDepth: 1
  })
  db.updateTaskStatus(stage.task_id, 'completed', '{"code":0}')
  const reopened = harness.reopenDatabase()
  const driver = pipelineDriver(runtime, reopened)
  await driver.restore([run.run_id])
  await driver.wake(run.run_id)
  expect(getPipelineRun(reopened, run.run_id).status).toBe('completed')
  expect(reopened.getTask(stage.task_id)).toMatchObject({
    status: 'completed',
    result: '{"code":0}'
  })
  expect(pipelineStages(reopened, run.run_id)[0]).toMatchObject({ status: 'completed' })
})
