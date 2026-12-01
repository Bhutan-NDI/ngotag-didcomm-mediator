import { readFileSync } from 'node:fs'

/**
 * Records the operator has decided, by name, to leave out of the migration. Nothing is left out unless it is
 * listed here.
 *
 * Format, one decision per line: `<record type> <record id> [# reason]`, or `<record type> *` to leave out every
 * record of a type. Blank lines and lines starting with `#` are ignored. Where a newline is awkward to pass (an
 * environment variable), `;` also ends a line.
 */
export class MigrationExclusions {
  private readonly ids = new Map<string, Set<string>>()
  private readonly wholeCategories = new Set<string>()

  public static none() {
    return new MigrationExclusions([])
  }

  public static fromFile(path: string) {
    return MigrationExclusions.parse(readFileSync(path, 'utf8'))
  }

  public static parse(content: string) {
    const entries: Array<{ category: string; id: string }> = []

    content.split(/\r?\n|;/).forEach((rawLine, index) => {
      const line = rawLine.replace(/#.*$/, '').trim()
      if (line.length === 0) return

      const parts = line.split(/\s+/)
      if (parts.length !== 2) {
        throw new Error(`Exclusions entry ${index + 1}: expected '<record type> <record id | *>', got '${line}'`)
      }
      entries.push({ category: parts[0], id: parts[1] })
    })

    return new MigrationExclusions(entries)
  }

  private constructor(entries: Array<{ category: string; id: string }>) {
    for (const { category, id } of entries) {
      if (id === '*') {
        this.wholeCategories.add(category)
        continue
      }
      const ids = this.ids.get(category) ?? new Set<string>()
      ids.add(id)
      this.ids.set(category, ids)
    }
  }

  public excludesCategory(category: string) {
    return this.wholeCategories.has(category)
  }

  public excludes(category: string, id: string) {
    return this.wholeCategories.has(category) || (this.ids.get(category)?.has(id) ?? false)
  }

  public get isEmpty() {
    return this.wholeCategories.size === 0 && this.ids.size === 0
  }

  /** Every single-record decision, so the caller can check that each one names a record that exists. */
  public listedRecords(): Array<{ category: string; id: string }> {
    return [...this.ids.entries()].flatMap(([category, ids]) => [...ids].map((id) => ({ category, id })))
  }

  public listedCategories(): string[] {
    return [...this.wholeCategories]
  }
}
