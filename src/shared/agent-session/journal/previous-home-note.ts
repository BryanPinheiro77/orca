import { isOrcaSessionId } from '../identity/orca-session-address'
import { parseAgentJournalItemKey } from './agent-session-journal-item-key'

export const PREVIOUS_HOME_PRESENTATION = 'previous-home'
export const PREVIOUS_HOME_PREFIX = 'previous-home:'
export const PREVIOUS_HOME_LABEL = 'Previous Home Chat'

/** Only a host-authored journal identity can supply the history target. */
export function previousHomeSessionId(itemId?: string): string | null {
  const identity = itemId && parseAgentJournalItemKey(itemId)
  if (
    !identity ||
    identity.provider !== 'orca' ||
    !identity.clientMessageId.startsWith(PREVIOUS_HOME_PREFIX)
  ) {
    return null
  }
  const id = identity.clientMessageId.slice(PREVIOUS_HOME_PREFIX.length)
  return isOrcaSessionId(id) ? id : null
}
