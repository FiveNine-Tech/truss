import assert from 'node:assert/strict'
import { realpathSync } from 'node:fs'
import { registerHooks } from 'node:module'
import { join, sep } from 'node:path'
import { fileURLToPath } from 'node:url'

// Check Node's actual resolution from each importer, including the two installed bins.
registerHooks({
  resolve(specifier, context, nextResolve) {
    const result = nextResolve(specifier, context)
    if (result.url.startsWith('file:')) {
      const file = realpathSync(fileURLToPath(result.url))
      assert(file.startsWith(import.meta.dirname + sep), 'Import outside the temporary installation')
      if (specifier.startsWith('@truss/')) {
        assert.equal(file, join(import.meta.dirname, 'node_modules', specifier, 'dist/index.js'))
      }
    }
    return result
  }
})
