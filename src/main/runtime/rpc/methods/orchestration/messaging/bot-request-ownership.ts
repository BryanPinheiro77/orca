import { ORCA_SESSION_ADDRESS_PREFIX } from '../../../../../../shared/agent-session/identity/orca-session-address-prefix'
import type { OrchestrationDb } from '../../../../orchestration/db/orchestration-db'

/** Run mailboxes this chat coordinated that have no other live coordinator now. */
export function ownedRunMailboxes(db: OrchestrationDb, onlyTo: string): Set<string> {
  const rows = db.db
    .prepare(
      `SELECT h.run_id AS run_id
         FROM run_coordinator_handles h
         JOIN runs r ON r.id = h.run_id
        WHERE h.terminal_handle = ?
          AND (r.coordinator_orca_session_id IS NULL OR r.coordinator_orca_session_id = ?)`
    )
    .all(`${ORCA_SESSION_ADDRESS_PREFIX}${onlyTo}`, onlyTo)
  return new Set(
    rows.flatMap((row) => (typeof row.run_id === 'string' ? [`run:${row.run_id}`] : []))
  )
}

/** Automatic rotation must wait for requests that a manual reset would discard. */
export function hasPendingHomeRequests(
  db: OrchestrationDb,
  botId: string,
  lineage: readonly string[]
): boolean {
  const targets = new Set(lineage.map((id) => ORCA_SESSION_ADDRESS_PREFIX + id))
  if (db.listUnreadBotRequests(botId).some(({ message }) => targets.has(message.to_handle))) {
    return true
  }
  const handoffs = db.listOpenBotHandoffs(botId)
  if (handoffs.some(({ message }) => targets.has(message.to_handle))) {
    return true
  }
  const runs = new Set(
    handoffs.map(({ message }) => message.to_handle).filter((to) => to.startsWith('run:'))
  )
  return (
    runs.size > 0 && lineage.some((id) => [...ownedRunMailboxes(db, id)].some((to) => runs.has(to)))
  )
}
