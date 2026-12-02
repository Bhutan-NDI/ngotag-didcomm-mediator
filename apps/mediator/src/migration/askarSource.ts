import { AskarModuleConfig, AskarStoreManager } from '@credo-ts/askar'
import type { AgentContext } from '@credo-ts/core'
import { EntryList, type EntryObject } from '@openwallet-foundation/askar-nodejs'

/** Reads records from the old Askar store. It never writes to it. */
export class AskarRecordSource {
  public constructor(private readonly agentContext: AgentContext) {}

  /** Every record of one type, or of every type when `category` is left out, in the order the store keeps them. */
  public async *entries(category?: string): AsyncGenerator<EntryObject> {
    const askar = this.agentContext.resolve(AskarModuleConfig).askar
    const { store, profile } = await this.agentContext
      .resolve(AskarStoreManager)
      .getInitializedStoreWithProfile(this.agentContext)

    const scanHandle = await askar.scanStart({ storeHandle: store.handle, profile, category })
    try {
      while (true) {
        const listHandle = await askar.scanNext({ scanHandle })
        if (!listHandle) return

        try {
          const list = new EntryList({ handle: listHandle })
          for (let index = 0; index < list.length; index++) {
            yield list.getEntryByIndex(index).toJson()
          }
        } finally {
          listHandle.free()
        }
      }
    } finally {
      scanHandle.free()
    }
  }

  public async fetch(category: string, id: string): Promise<EntryObject | null> {
    const { store, profile } = await this.agentContext
      .resolve(AskarStoreManager)
      .getInitializedStoreWithProfile(this.agentContext)

    const session = await store.session(profile).open()
    try {
      return await session.fetch({ category, name: id })
    } finally {
      await session.close()
    }
  }
}

/** Parses the JSON value of an Askar entry. */
export function entryValue(entry: EntryObject): Record<string, unknown> {
  return typeof entry.value === 'string' ? JSON.parse(entry.value) : entry.value
}
