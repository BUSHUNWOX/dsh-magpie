/**
 * dsh-magpie — run yetone/magpie as a managed sidecar inside DeepSeek
 * Harness and expose its gateway as the `magpie` model provider.
 *
 * Zero dependencies, no build step. The plugin:
 *   1. downloads the official magpie terminal build for this platform
 *      (SHA-256 verified against the GitHub release digest) when no
 *      magpie binary is configured or found on PATH;
 *   2. spawns `magpie serve` with an isolated config/home directory,
 *      telemetry off and subscription-account discovery off by default;
 *   3. registers an LLM adapter for provider route `magpie` speaking
 *      OpenAI Chat Completions to the magpie gateway, with the model
 *      catalog read live from `GET /v1/models`.
 *
 * If a magpie gateway is already answering at `gatewayUrl`, the plugin
 * uses it as-is and spawns nothing. Point `gatewayUrl` at a remote
 * magpie (with `apiKey` set to a gateway key) for connector-only mode.
 *
 * @module dsh-magpie
 */
import { spawn } from 'node:child_process'
import { request as httpRequest } from 'node:http'
import { createHash, randomBytes } from 'node:crypto'
import { createWriteStream, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { access, chmod, mkdir, readFile, rename, unlink, writeFile } from 'node:fs/promises'
import { constants as fsConstants } from 'node:fs'
import { homedir } from 'node:os'
import { delimiter, dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { pipeline } from 'node:stream/promises'
import { Readable } from 'node:stream'

export const name = 'magpie'
export const inject = ['llm']

const PLUGIN_VERSION = '0.2.8'
const RELEASES_REPO = 'yetone/magpie-releases'

/** Semver-ish compare for self-update: a release outranks its prereleases. */
export function isNewerVersion(latest, current) {
  const parse = (v) => {
    const [core, pre = ''] = String(v).replace(/^v/, '').split('-', 2)
    return { nums: core.split('.').map((n) => parseInt(n, 10) || 0), pre: pre ? pre.split('.') : null }
  }
  const a = parse(latest); const b = parse(current)
  for (let i = 0; i < 3; i++) { if ((a.nums[i] || 0) !== (b.nums[i] || 0)) return (a.nums[i] || 0) > (b.nums[i] || 0) }
  if (!a.pre && b.pre) return true
  if (a.pre && !b.pre) return false
  if (!a.pre && !b.pre) return false
  for (let i = 0; i < Math.max(a.pre.length, b.pre.length); i++) {
    if (a.pre[i] === undefined) return false
    if (b.pre[i] === undefined) return true
    const na = /^\d+$/.test(a.pre[i]) ? Number(a.pre[i]) : null
    const nb = /^\d+$/.test(b.pre[i]) ? Number(b.pre[i]) : null
    if (na !== null && nb !== null) { if (na !== nb) return na > nb }
    else if (a.pre[i] !== b.pre[i]) return a.pre[i] > b.pre[i]
  }
  return false
}

function unwrap(value) {
  if (value && typeof value === 'object' && typeof value.get === 'function') return value.get()
  return value
}

function normalizeConfig(raw = {}) {
  const get = (key, fallback) => {
    const value = unwrap(raw?.[key])
    return value === undefined || value === null || value === '' ? fallback : value
  }
  const gatewayUrl = String(get('gatewayUrl', 'http://127.0.0.1:3425')).replace(/\/+$/, '')
  return {
    gatewayUrl,
    apiKey: String(get('apiKey', process.env.MAGPIE_GATEWAY_KEY || 'magpie')),
    autostart: get('autostart', true) !== false,
    autoDownload: get('autoDownload', true) !== false,
    magpieVersion: String(get('magpieVersion', 'latest')),
    binaryPath: String(get('binaryPath', '')),
    web: get('web', true) !== false,
    webPort: Number(get('webPort', 3430)) || 3430,
    webProxy: get('webProxy', true) !== false,
    webProxyPath: `/${String(get('webProxyPath', '/magpie')).replace(/^\/+|\/+$/g, '')}`,
    // Name kept for config compatibility. true (default) = the proxy
    // signs in to magpie server-side and the web key never reaches the
    // browser; false = no auto sign-in, the page shows magpie's own
    // Sign in form and the user pastes the key manually.
    webEmbedKey: get('webEmbedKey', true) !== false,
    // false = do not register the automatic `magpie` provider (e.g.
    // when the gateway is already wired as a manual model channel and
    // the duplicate entry is unwanted). The panel/sidecar still run.
    registerProvider: get('registerProvider', true) !== false,
    isolateConfig: get('isolateConfig', true) !== false,
    noAccounts: get('noAccounts', false) === true,
    doNotTrack: get('doNotTrack', true) !== false,
    stateDir: String(get('stateDir', join(process.env.DSH_HOME || join(homedir(), '.dsh'), 'magpie-plugin'))),
    startTimeoutMs: Number(get('startTimeoutMs', 180000)) || 180000,
  }
}

/** Remove a secret value from text that may be logged or surfaced. */
function scrubSecret(text, secret) {
  const out = String(text ?? '')
  return secret && secret.length >= 3 ? out.split(secret).join('***') : out
}

function isLoopback(url) {
  try {
    const { hostname } = new URL(url)
    return hostname === '127.0.0.1' || hostname === 'localhost' || hostname === '::1'
  } catch {
    return false
  }
}

async function exists(path) {
  try {
    await access(path, fsConstants.F_OK)
    return true
  } catch {
    return false
  }
}

async function findOnPath(command) {
  const names = process.platform === 'win32' ? [`${command}.exe`, command] : [command]
  for (const dir of (process.env.PATH || '').split(delimiter).filter(Boolean)) {
    for (const candidate of names) {
      const full = join(dir, candidate)
      if (await exists(full)) return full
    }
  }
  return ''
}

function assetNames() {
  const os = { linux: 'linux', darwin: 'darwin', win32: 'windows' }[process.platform]
  const arch = { x64: 'amd64', arm64: 'arm64' }[process.arch]
  if (!os || !arch) return []
  const base = `magpie-cli-${os}-${arch}`
  return process.platform === 'win32' ? [`${base}.exe`, base] : [base]
}

class MagpieSidecar {
  constructor(ctx, config) {
    this.ctx = ctx
    this.config = config
    this.child = null
    this.disposed = false
    this.restarts = 0
    this.readyPromise = null
    this.webSession = '' // cached "name=value; ..." for the magpie web UI
    this.webSessionPromise = null
    this.log = ctx.logger ?? console
  }

  headers() {
    return {
      authorization: `Bearer ${this.config.apiKey}`,
      'user-agent': `deepseek-harness (dsh-magpie/${PLUGIN_VERSION})`,
    }
  }

  async gatewayUp(timeoutMs = 2000) {
    try {
      const res = await fetch(`${this.config.gatewayUrl}/v1/models`, {
        headers: this.headers(),
        signal: AbortSignal.timeout(timeoutMs),
      })
      return res.ok
    } catch {
      return false
    }
  }

  /** Ensure the gateway answers; resolves true when it does. */
  ensure() {
    if (!this.readyPromise) {
      this.readyPromise = this.#ensure().catch((error) => {
        this.readyPromise = null
        throw error
      })
    }
    return this.readyPromise
  }

  async #ensure() {
    if (await this.gatewayUp()) return true
    if (!this.config.autostart || !isLoopback(this.config.gatewayUrl)) return false
    const binary = await this.#resolveBinary()
    if (!binary) return false
    await this.#spawn(binary)
    const deadline = Date.now() + this.config.startTimeoutMs
    while (Date.now() < deadline) {
      if (this.disposed) return false
      if (await this.gatewayUp()) {
        this.log.info?.(`[dsh-magpie] gateway ready at ${this.config.gatewayUrl}`)
        return true
      }
      await new Promise((resolve) => setTimeout(resolve, 500))
    }
    this.log.warn?.('[dsh-magpie] gateway did not come up before the start timeout')
    return false
  }

  async #resolveBinary() {
    const { config } = this
    if (config.binaryPath) {
      if (await exists(config.binaryPath)) return config.binaryPath
      this.log.warn?.(`[dsh-magpie] configured binaryPath does not exist: ${config.binaryPath}`)
      return ''
    }
    const local = join(config.stateDir, 'bin', process.platform === 'win32' ? 'magpie.exe' : 'magpie')
    if (await exists(local)) return local
    const onPath = await findOnPath('magpie')
    if (onPath) return onPath
    if (!config.autoDownload) {
      this.log.warn?.('[dsh-magpie] no magpie binary found and autoDownload is off')
      return ''
    }
    return this.#download(local)
  }

  async #download(destination) {
    const names = assetNames()
    if (names.length === 0) {
      this.log.warn?.(`[dsh-magpie] no magpie terminal build for ${process.platform}/${process.arch}; set gatewayUrl to a remote magpie`)
      return ''
    }
    const { magpieVersion } = this.config
    this.log.info?.(`[dsh-magpie] downloading magpie (${magpieVersion}) for ${process.platform}/${process.arch}…`)
    // Prefer the GitHub API: it carries the asset SHA-256 digest. The
    // unauthenticated API is rate-limited per IP, so fall back to the
    // direct release download URL (no digest) when lookup fails.
    let asset = null
    let tag = magpieVersion
    try {
      const api = magpieVersion === 'latest'
        ? `https://api.github.com/repos/${RELEASES_REPO}/releases/latest`
        : `https://api.github.com/repos/${RELEASES_REPO}/releases/tags/${encodeURIComponent(magpieVersion)}`
      const metaRes = await fetch(api, { headers: { accept: 'application/vnd.github+json', 'user-agent': `dsh-magpie/${PLUGIN_VERSION}` } })
      if (!metaRes.ok) throw new Error(`HTTP ${metaRes.status}`)
      const release = await metaRes.json()
      tag = release.tag_name || tag
      asset = (release.assets || []).find((a) => names.includes(a.name)) || null
      if (!asset) throw new Error(`release ${tag} has no asset named ${names.join(' or ')}`)
    } catch (error) {
      this.log.warn?.(`[dsh-magpie] release lookup failed (${error.message}); falling back to direct download without digest verification`)
      const base = magpieVersion === 'latest'
        ? `https://github.com/${RELEASES_REPO}/releases/latest/download`
        : `https://github.com/${RELEASES_REPO}/releases/download/${encodeURIComponent(magpieVersion)}`
      asset = { name: names[0], browser_download_url: `${base}/${names[0]}`, digest: '' }
    }
    const res = await fetch(asset.browser_download_url, { headers: { 'user-agent': `dsh-magpie/${PLUGIN_VERSION}` } })
    if (!res.ok || !res.body) throw new Error(`magpie download failed: HTTP ${res.status}`)
    await mkdir(dirname(destination), { recursive: true })
    const tmp = `${destination}.download-${process.pid}`
    const hash = createHash('sha256')
    const counter = new TransformStream({
      transform(chunk, controller) {
        hash.update(chunk)
        controller.enqueue(chunk)
      },
    })
    try {
      await pipeline(Readable.fromWeb(res.body.pipeThrough(counter)), createWriteStream(tmp, { mode: 0o755 }))
    } catch (error) {
      await unlink(tmp).catch(() => {})
      throw error
    }
    const digest = typeof asset.digest === 'string' && asset.digest.startsWith('sha256:') ? asset.digest.slice(7) : ''
    if (digest && hash.digest('hex') !== digest) {
      await unlink(tmp).catch(() => {})
      throw new Error('magpie download failed SHA-256 verification against the GitHub release digest; not installing it')
    }
    if (!digest) this.log.warn?.('[dsh-magpie] release asset carried no SHA-256 digest; installed without verification')
    await chmod(tmp, 0o755).catch(() => {})
    await rename(tmp, destination)
    this.log.info?.(`[dsh-magpie] magpie ${tag} installed to ${destination}`)
    return destination
  }

  webKey() {
    if (this.cachedWebKey) return this.cachedWebKey
    const path = join(this.config.stateDir, 'web-key')
    try {
      const existing = readFileSync(path, 'utf8').trim()
      if (existing.length >= 16) return (this.cachedWebKey = existing)
    } catch { /* first run */ }
    const key = randomBytes(24).toString('hex')
    mkdirSync(this.config.stateDir, { recursive: true })
    writeFileSync(path, key, { mode: 0o600 })
    return (this.cachedWebKey = key)
  }

  /** Merge `set-cookie` values into the cached web session. Cookie
   * names are taken from upstream as-is (never assumed). Returns the
   * cached Cookie header value. */
  absorbWebCookies(setCookie) {
    const jar = new Map()
    for (const pair of this.webSession.split(';')) {
      const eq = pair.indexOf('=')
      if (eq > 0) jar.set(pair.slice(0, eq).trim(), pair.slice(eq + 1).trim())
    }
    const values = Array.isArray(setCookie) ? setCookie : setCookie ? [setCookie] : []
    for (const value of values) {
      const first = String(value).split(';', 1)[0]
      const eq = first.indexOf('=')
      if (eq <= 0) continue
      const name = first.slice(0, eq).trim()
      const val = first.slice(eq + 1).trim()
      if (!name) continue
      if (!val || /;\s*max-age=0(?:;|$)/i.test(String(value))) jar.delete(name)
      else jar.set(name, val)
    }
    this.webSession = [...jar.entries()].map(([n, v]) => `${n}=${v}`).join('; ')
    return this.webSession
  }

  /** Drop the cached session, but only if it is still the one the
   * caller used (a concurrent refresh may already have replaced it). */
  invalidateWebSession(used) {
    if (!used || this.webSession === used) this.webSession = ''
  }

  /**
   * Server-side magpie web sign-in: exchange the web key for a session
   * cookie directly with the loopback magpie web server and cache it.
   * The browser/WebView never sees the key or the cookie, so cookie
   * policies that drop SameSite cookies across redirects/iframes (the
   * "stuck on Sign in" failure) cannot break the panel. Single-flight.
   */
  webSessionCookie(forceRefresh = false) {
    if (this.webSession && !forceRefresh) return Promise.resolve(this.webSession)
    if (!this.webSessionPromise) {
      this.webSessionPromise = this.#exchangeWebSession()
        .catch((error) => {
          this.log.warn?.(`[dsh-magpie] magpie web sign-in exchange failed: ${error.message}`)
          return ''
        })
        .finally(() => { this.webSessionPromise = null })
    }
    return this.webSessionPromise
  }

  async #exchangeWebSession() {
    let path = `/?k=${encodeURIComponent(this.webKey())}`
    for (let hop = 0; hop < 4; hop++) {
      const { status, headers } = await new Promise((resolve, reject) => {
        const req = httpRequest(
          {
            host: '127.0.0.1',
            port: this.config.webPort,
            path,
            method: 'GET',
            headers: {
              host: `127.0.0.1:${this.config.webPort}`,
              ...(this.webSession ? { cookie: this.webSession } : {}),
            },
          },
          (res) => {
            res.resume()
            res.on('end', () => resolve({ status: res.statusCode || 0, headers: res.headers }))
            res.on('error', reject)
          },
        )
        req.on('error', reject)
        req.end()
      })
      if (headers['set-cookie']) this.absorbWebCookies(headers['set-cookie'])
      const location = headers.location
      if (status >= 300 && status < 400 && typeof location === 'string' && location) {
        // Follow the sign-in redirect once or twice; the session cookie
        // usually arrives on the first hop, but do not assume that.
        const next = new URL(location, `http://127.0.0.1:${this.config.webPort}`)
        if (next.hostname !== '127.0.0.1' && next.hostname !== 'localhost') break
        path = next.pathname + next.search
        continue
      }
      break
    }
    return this.webSession
  }

  async #spawn(binary) {
    if (this.child) return
    const { config } = this
    const env = { ...process.env }
    if (config.doNotTrack) env.DO_NOT_TRACK = '1'
    if (config.noAccounts) env.MAGPIE_NO_ACCOUNTS = '1'
    if (config.isolateConfig) {
      const home = join(config.stateDir, 'home')
      const configHome = join(config.stateDir, 'config')
      await mkdir(home, { recursive: true })
      await mkdir(configHome, { recursive: true })
      env.HOME = home
      env.XDG_CONFIG_HOME = configHome
      env.APPDATA = configHome
      env.LOCALAPPDATA = configHome
      env.USERPROFILE = home
    }
    const args = ['serve']
    if (config.web) {
      env.MAGPIE_WEB_KEY = this.webKey()
      args.push(`--web=127.0.0.1:${config.webPort}`)
      this.log.info?.(`[dsh-magpie] management page on 127.0.0.1:${config.webPort} (web key in ${join(config.stateDir, 'web-key')})`)
    }
    const child = spawn(binary, args, { env, stdio: ['ignore', 'pipe', 'pipe'] })
    this.child = child
    const forward = (stream) => {
      let buffer = ''
      stream.setEncoding('utf8')
      stream.on('data', (chunk) => {
        buffer += chunk
        const lines = buffer.split('\n')
        buffer = lines.pop() ?? ''
        for (const line of lines) if (line.trim()) this.log.info?.(`[magpie] ${line}`)
      })
    }
    forward(child.stdout)
    forward(child.stderr)
    child.on('error', (error) => this.log.warn?.(`[dsh-magpie] magpie failed to start: ${error.message}`))
    child.on('exit', (code, signal) => {
      if (this.child === child) this.child = null
      this.readyPromise = null
      if (this.disposed) return
      this.log.warn?.(`[dsh-magpie] magpie exited (code=${code} signal=${signal})`)
      if (this.restarts < 3) {
        this.restarts += 1
        setTimeout(() => { if (!this.disposed) this.ensure().catch(() => {}) }, 2000 * this.restarts).unref?.()
      }
    })
  }

  dispose() {
    this.disposed = true
    const child = this.child
    this.child = null
    if (!child) return
    child.kill('SIGTERM')
    setTimeout(() => { try { child.kill('SIGKILL') } catch { /* already gone */ } }, 5000).unref?.()
  }
}

function textOf(blocks) {
  return (blocks || []).filter((b) => b.type === 'text').map((b) => b.text).join('')
}

async function toOpenAiMessages(ctx, options) {
  const messages = []
  if (options.system) messages.push({ role: 'system', content: options.system })
  for (const message of options.messages || []) {
    const blocks = message.content || []
    if (message.role === 'system' || message.role === 'developer') {
      const text = textOf(blocks)
      if (text) messages.push({ role: 'system', content: text })
    } else if (message.role === 'user') {
      const parts = []
      for (const block of blocks) {
        if (block.type === 'text') {
          if (block.text) parts.push({ type: 'text', text: block.text })
        } else if (block.type === 'image' && block.offloaded !== true) {
          const url = await imageDataUrl(ctx, block, options.signal)
          parts.push(url
            ? { type: 'image_url', image_url: { url } }
            : { type: 'text', text: '[image attachment omitted: could not be read]' })
        } else if (block.type === 'file') {
          parts.push({ type: 'text', text: `[file attachment: ${block.attachment?.name || 'unnamed'}]` })
        }
      }
      const onlyText = parts.every((p) => p.type === 'text')
      messages.push({ role: 'user', content: onlyText ? parts.map((p) => p.text).join('') : parts })
    } else if (message.role === 'assistant') {
      const entry = { role: 'assistant', content: textOf(blocks) || null }
      const reasoning = blocks.filter((b) => b.type === 'reasoning').map((b) => b.text).join('')
      if (reasoning) entry.reasoning_content = reasoning
      const toolCalls = blocks.filter((b) => b.type === 'tool-call').map((b) => ({
        id: b.id,
        type: 'function',
        function: { name: b.name, arguments: b.arguments || '{}' },
      }))
      if (toolCalls.length) entry.tool_calls = toolCalls
      messages.push(entry)
    } else if (message.role === 'tool') {
      messages.push({ role: 'tool', tool_call_id: message.toolCallId, content: textOf(blocks) })
    }
  }
  return messages
}

async function imageDataUrl(ctx, block, signal) {
  try {
    const attachments = ctx.get?.('attachments')
    if (!attachments?.readImageRequest) return ''
    const ref = block.attachment
    const image = await attachments.readImageRequest(ref, { width: ref.width, height: ref.height, maxBytes: ref.bytes }, signal)
    return `data:${image.mediaType};base64,${Buffer.from(image.data).toString('base64')}`
  } catch {
    return ''
  }
}


function reasoningInfo(row) {
  if (!row) return undefined
  const raw = []
  for (const list of [row.supported_reasoning_levels, row.reasoning_levels, row.efforts]) {
    if (!Array.isArray(list)) continue
    for (const item of list) {
      const id = typeof item === 'string' ? item : item?.effort || item?.id || item?.name
      if (typeof id === 'string' && id && !raw.includes(id)) raw.push(id)
    }
    if (raw.length) break
  }
  if (!raw.length && row.reasoning) raw.push('low', 'medium', 'high')
  if (!raw.length) return undefined
  return { efforts: raw.map((id) => ({ id, name: id })) }
}

function inputModalities(row) {
  const raw = row?.input_modalities || row?.modalities
  if (Array.isArray(raw)) {
    const modes = raw.filter((m) => m === 'text' || m === 'image')
    if (modes.length) return modes.includes('text') ? modes : ['text', ...modes]
  }
  return ['text', 'image']
}

class MagpieAdapter {
  constructor(ctx, config, sidecar) {
    this.ctx = ctx
    this.config = config
    this.sidecar = sidecar
    this.catalog = []
    this.catalogAt = 0
  }

  providerInfo(provider) {
    return { id: provider, name: 'Magpie' }
  }

  providerRetryPolicy() {
    return undefined
  }

  // Defaults mirroring the host LlmAdapter base class. This adapter is a
  // plain class (zero-dependency bundle, no dsh-llm import), so it must
  // provide every method newer dsh runtimes call on registrations —
  // prepareCall missing here is what made every automatic-provider call
  // fail instantly with "adapter.prepareCall is not a function".
  imageRequestPricing() {
    return undefined
  }

  imageRequestTarget(_provider, _model, image) {
    return {
      width: image.width,
      height: image.height,
      maxImageBytes: image.bytes,
      imageTargetBytes: image.bytes,
    }
  }

  async prepareCall(provider, model, signal) {
    return {
      model: await this.resolveModel(provider, model, signal),
      stream: (options) => this.stream(options),
    }
  }

  async #fetchCatalog(signal) {
    const res = await fetch(`${this.config.gatewayUrl}/v1/models`, {
      headers: this.sidecar.headers(),
      signal,
    })
    if (!res.ok) {
      const detail = scrubSecret(await res.text().catch(() => ''), this.config.apiKey).slice(0, 500)
      throw new Error(`magpie /v1/models answered HTTP ${res.status}${detail ? `: ${detail}` : ''}`)
    }
    const body = await res.json()
    const rows = Array.isArray(body?.data) ? body.data : Array.isArray(body?.models) ? body.models : []
    this.catalog = rows.filter((row) => row && typeof row.id === 'string')
    this.catalogAt = Date.now()
    return this.catalog
  }

  async listModels(provider) {
    try {
      if (Date.now() - this.catalogAt > 30000) {
        const ready = await Promise.race([
          this.sidecar.ensure(),
          new Promise((resolve) => setTimeout(() => resolve(false), this.config.startTimeoutMs).unref?.()),
        ])
        if (ready) await this.#fetchCatalog(AbortSignal.timeout(10000))
      }
    } catch (error) {
      this.ctx.logger?.warn?.(`[dsh-magpie] model list unavailable: ${error.message}`)
    }
    return this.catalog.map((row) => ({
      provider,
      id: row.id,
      name: row.name || row.display_name || row.id,
      inputModalities: inputModalities(row),
    }))
  }

  async resolveModel(provider, model, signal) {
    let row = this.catalog.find((entry) => entry.id === model)
    if (!row && Date.now() - this.catalogAt > 30000) {
      try {
        if (await this.sidecar.ensure()) row = (await this.#fetchCatalog(signal || AbortSignal.timeout(10000))).find((entry) => entry.id === model)
      } catch { /* fall through to defaults */ }
    }
    const contextWindow = row?.context_window || row?.context_length || row?.contextWindow || row?.max_context_tokens || 262144
    const resolved = {
      provider,
      id: model,
      name: row?.display_name || row?.name || model,
      inputModalities: inputModalities(row),
      context: { contextWindow },
    }
    const reasoning = reasoningInfo(row)
    if (reasoning) resolved.reasoning = reasoning
    const maxTokens = row?.max_output_tokens || row?.maxTokens
    if (maxTokens) resolved.defaultMaxTokens = maxTokens
    return resolved
  }

  async *stream(options) {
    const ready = await this.sidecar.ensure()
    if (!ready && !(await this.sidecar.gatewayUp())) {
      throw new Error(
        `magpie gateway is not reachable at ${this.config.gatewayUrl}. `
        + 'Install magpie on this host, enable autostart/autoDownload, or point gatewayUrl at a running magpie.',
      )
    }
    const body = {
      model: options.model,
      messages: await toOpenAiMessages(this.ctx, options),
      stream: true,
      stream_options: { include_usage: true },
    }
    if (options.tools?.length) {
      body.tools = options.tools.map((tool) => ({
        type: 'function',
        function: { name: tool.name, description: tool.description, parameters: tool.parameters },
      }))
    }
    if (options.temperature !== undefined) body.temperature = options.temperature
    if (options.maxTokens !== undefined) body.max_tokens = options.maxTokens
    if (options.stop?.length) body.stop = options.stop
    if (options.reasoningEffort && options.reasoningEffort !== 'off') body.reasoning_effort = options.reasoningEffort

    const res = await fetch(`${this.config.gatewayUrl}/v1/chat/completions`, {
      method: 'POST',
      headers: { ...this.sidecar.headers(), 'content-type': 'application/json' },
      body: JSON.stringify(body),
      signal: options.signal,
    })
    if (!res.ok || !res.body) {
      const detail = scrubSecret(await res.text().catch(() => ''), this.config.apiKey).slice(0, 500)
      const message = `magpie gateway answered HTTP ${res.status} for model "${options.model}"${detail ? `: ${detail}` : ''}`
      this.ctx.logger?.warn?.(`[dsh-magpie] ${message}`)
      throw new Error(message)
    }
    // Some gateway paths answer a plain JSON error (or completion)
    // instead of an SSE stream even when stream:true was requested.
    // Surface that instead of yielding an empty, unexplained turn.
    const contentType = String(res.headers.get('content-type') || '')
    if (contentType.includes('application/json')) {
      const payload = await res.json().catch(() => null)
      const upstreamError = payload?.error?.message || payload?.error || payload?.message
      if (upstreamError) {
        const message = `magpie gateway error for model "${options.model}": ${scrubSecret(upstreamError, this.config.apiKey).slice(0, 500)}`
        this.ctx.logger?.warn?.(`[dsh-magpie] ${message}`)
        throw new Error(message)
      }
      const text = payload?.choices?.[0]?.message?.content || ''
      if (text) {
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text }
        yield { type: 'block-end', index: 0, block: { type: 'text', text } }
      }
      yield { type: 'finish', reason: { kind: 'stop' } }
      return
    }

    const blocks = new Map() // key -> {index, type, text, id, name, arguments}
    let nextIndex = 0
    const open = (key, blockType, extra = {}) => {
      let block = blocks.get(key)
      if (!block) {
        block = { index: nextIndex++, type: blockType, text: '', arguments: '', ...extra }
        blocks.set(key, block)
        return { block, started: { type: 'block-start', index: block.index, blockType } }
      }
      return { block, started: null }
    }
    let finishReason = 'stop'
    let usage = null

    const apiKey = this.config.apiKey
    const handle = function* (chunk) {
      if (chunk.error) {
        const upstreamError = chunk.error?.message || chunk.error
        throw new Error(
          `magpie gateway error for model "${options.model}": ${scrubSecret(upstreamError, apiKey).slice(0, 500)}`,
        )
      }
      const choice = chunk.choices?.[0]
      if (chunk.usage) {
        usage = {
          inputTokens: Math.max(0, (chunk.usage.prompt_tokens || 0) - (chunk.usage.prompt_tokens_details?.cached_tokens || 0)),
          outputTokens: chunk.usage.completion_tokens || 0,
          ...(chunk.usage.total_tokens ? { totalTokens: chunk.usage.total_tokens } : {}),
          ...(chunk.usage.prompt_tokens_details?.cached_tokens
            ? { cacheReadTokens: chunk.usage.prompt_tokens_details.cached_tokens }
            : {}),
          ...(chunk.usage.completion_tokens_details?.reasoning_tokens
            ? { reasoningTokens: chunk.usage.completion_tokens_details.reasoning_tokens }
            : {}),
        }
      }
      if (!choice) return
      const delta = choice.delta || {}
      const reasoning = delta.reasoning_content ?? delta.reasoning
      if (reasoning) {
        const { block, started } = open('reasoning', 'reasoning')
        if (started) yield started
        block.text += reasoning
        yield { type: 'reasoning-delta', index: block.index, text: reasoning }
      }
      if (delta.content) {
        const { block, started } = open('text', 'text')
        if (started) yield started
        block.text += delta.content
        yield { type: 'text-delta', index: block.index, text: delta.content }
      }
      for (const call of delta.tool_calls || []) {
        const key = `tool:${call.index ?? 0}`
        const { block, started } = open(key, 'tool-call', { id: call.id || `call_${call.index ?? 0}`, name: '' })
        if (started) yield started
        if (call.id) block.id = call.id
        const nameDelta = call.function?.name || ''
        if (nameDelta) block.name += nameDelta
        const argsDelta = call.function?.arguments || ''
        if (argsDelta) block.arguments += argsDelta
        yield {
          type: 'tool-call-delta',
          index: block.index,
          id: block.id,
          ...(nameDelta ? { name: nameDelta } : {}),
          argumentsDelta: argsDelta,
        }
      }
      if (choice.finish_reason) finishReason = choice.finish_reason
    }

    const reader = res.body.getReader()
    const decoder = new TextDecoder()
    let buffer = ''
    for (;;) {
      const { done, value } = await reader.read()
      if (done) break
      buffer += decoder.decode(value, { stream: true })
      let boundary
      while ((boundary = buffer.indexOf('\n\n')) >= 0) {
        const event = buffer.slice(0, boundary)
        buffer = buffer.slice(boundary + 2)
        for (const line of event.split('\n')) {
          const trimmed = line.trim()
          if (!trimmed.startsWith('data:')) continue
          const data = trimmed.slice(5).trim()
          if (!data || data === '[DONE]') continue
          yield* handle(JSON.parse(data))
        }
      }
    }

    for (const block of [...blocks.values()].sort((a, b) => a.index - b.index)) {
      const assembled = block.type === 'tool-call'
        ? { type: 'tool-call', id: block.id, name: block.name, arguments: block.arguments || '{}' }
        : { type: block.type, text: block.text }
      yield { type: 'block-end', index: block.index, block: assembled }
    }
    if (usage) yield { type: 'usage', usage }
    const kind = finishReason === 'tool_calls'
      ? 'tool-calls'
      : finishReason === 'length'
        ? 'max-tokens'
        : 'stop'
    yield { type: 'finish', reason: { kind } }
  }
}

/**
 * Reverse-proxy the magpie management page under the dsh web origin
 * (default `/magpie/`), so it opens from the same address as dsh
 * itself — phone included — while magpie keeps listening on loopback
 * only.
 *
 * Auto sign-in (webEmbedKey, default on): the proxy holds the magpie
 * web session server-side (see MagpieSidecar.webSessionCookie) and
 * injects it into upstream requests. The browser never receives the
 * web key or the session cookie, and browser cookies (including any
 * dsh session cookie) are never forwarded to magpie. This removes
 * the dependence on the browser/WebView keeping a SameSite cookie
 * across the sign-in redirect and iframe, which is what left the
 * panel stuck on magpie's Sign in page behind some relays/WebViews.
 * Note the trust boundary this creates: anyone who can reach this
 * dsh route can open the magpie panel, so it relies on dsh's own
 * route authentication. Set webEmbedKey: false to disable it.
 *
 * Manual mode (webEmbedKey: false): no server-side sign-in. The page
 * shows magpie's Sign in form; only magpie's own cookies (names
 * starting with `magpie_`) are forwarded upstream, never dsh cookies.
 */
function webProxyHandler(config, sidecar, log) {
  const prefix = config.webProxyPath
  const autoLogin = config.webEmbedKey
  return async (req, res) => {
    const url = new URL(req.url || '/', 'http://x')
    if (autoLogin) url.searchParams.delete('k')
    if (url.pathname === prefix) {
      const search = url.searchParams.toString()
      res.writeHead(303, { location: `${prefix}/${search ? `?${search}` : ''}` })
      res.end()
      return
    }
    const ready = await sidecar.ensure().catch(() => false)
    if (!ready) {
      res.writeHead(502, { 'content-type': 'text/plain; charset=utf-8' })
      res.end('magpie is still starting (first run downloads the binary); reload in a minute.')
      return
    }
    // Buffer the body so a 401 can be retried once with a refreshed
    // session. Management-page requests are small (JSON/form posts).
    const chunks = []
    for await (const chunk of req) chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk))
    const body = Buffer.concat(chunks)
    const search = url.searchParams.toString()
    const upstreamPath = (url.pathname.slice(prefix.length) || '/') + (search ? `?${search}` : '')

    const browserMagpieCookies = () => String(req.headers.cookie || '')
      .split(';')
      .map((pair) => pair.trim())
      .filter((pair) => /^magpie_[^=]*=/.test(pair))
      .join('; ')

    const attempt = (sessionCookie, retried) => new Promise((resolve) => {
      const headers = { ...req.headers, host: `127.0.0.1:${config.webPort}` }
      delete headers.connection
      delete headers['accept-encoding']
      delete headers['transfer-encoding']
      // Never forward browser credentials to magpie: dsh session
      // cookies and any Authorization header stay on this side.
      delete headers.cookie
      delete headers.authorization
      const cookie = autoLogin ? sessionCookie : browserMagpieCookies()
      if (cookie) headers.cookie = cookie
      if (body.length || !['GET', 'HEAD'].includes(req.method || 'GET')) {
        headers['content-length'] = String(body.length)
      } else {
        delete headers['content-length']
      }
      const upstream = httpRequest(
        { host: '127.0.0.1', port: config.webPort, path: upstreamPath, method: req.method, headers },
        (up) => {
          if (autoLogin && up.statusCode === 401 && !retried) {
            // Session expired or was never accepted: drop it, exchange
            // a fresh one and replay the request exactly once.
            up.resume()
            up.on('end', async () => {
              sidecar.invalidateWebSession(sessionCookie)
              const fresh = await sidecar.webSessionCookie(true)
              resolve(await attempt(fresh, true))
            })
            up.on('error', () => resolve(false))
            return
          }
          const out = { ...up.headers }
          if (typeof out.location === 'string' && out.location.startsWith('/')) {
            let location = prefix + out.location
            if (autoLogin) {
              const parsed = new URL(location, 'http://x')
              parsed.searchParams.delete('k')
              const rest = parsed.searchParams.toString()
              location = parsed.pathname + (rest ? `?${rest}` : '')
            }
            out.location = location
          }
          if (out['set-cookie']) {
            if (autoLogin) {
              // Keep any rotated session server-side; the browser
              // does not need (and must not depend on) this cookie.
              sidecar.absorbWebCookies(out['set-cookie'])
              delete out['set-cookie']
            } else {
              const cookies = Array.isArray(out['set-cookie']) ? out['set-cookie'] : [out['set-cookie']]
              out['set-cookie'] = cookies.map((cookie) => cookie.replace(/;\s*Path=\/(?=[;\s]|$)/i, `; Path=${prefix}/`))
            }
          }
          const type = String(out['content-type'] || '')
          const rewrite = /(?:javascript|ecmascript|text\/html)/.test(type)
          if (!rewrite) {
            res.writeHead(up.statusCode || 502, out)
            up.pipe(res)
            up.on('end', () => resolve(true))
            up.on('error', () => resolve(false))
            return
          }
          const parts = []
          up.on('data', (chunk) => parts.push(chunk))
          up.on('end', () => {
            // A few magpie scripts call absolute `/api/...`; make them
            // relative so they stay under the proxy prefix.
            const text = Buffer.concat(parts).toString('utf8')
              .replace(/(["'`])\/api\//g, '$1api/')
            delete out['content-length']
            delete out['content-encoding']
            res.writeHead(up.statusCode || 502, out)
            res.end(text)
            resolve(true)
          })
          up.on('error', () => resolve(false))
        },
      )
      upstream.on('error', (error) => {
        log.warn?.(`[dsh-magpie] management page proxy failed: ${error.message}`)
        if (!res.headersSent) {
          res.writeHead(502, { 'content-type': 'text/plain; charset=utf-8' })
          res.end('magpie management page is not reachable yet; reload in a minute.')
        }
        resolve(false)
      })
      upstream.end(body)
    })

    const session = autoLogin ? await sidecar.webSessionCookie() : ''
    await attempt(session, false)
  }
}

export function apply(ctx, rawConfig) {
  const config = normalizeConfig(rawConfig)
  const sidecar = new MagpieSidecar(ctx, config)
  const adapter = new MagpieAdapter(ctx, config, sidecar)
  if (config.registerProvider) {
    try {
      ctx.llm.registerAdapter(['magpie'], adapter)
      ctx.logger?.info?.(`[dsh-magpie] provider "magpie" registered (gateway ${config.gatewayUrl})`)
    } catch (error) {
      ctx.logger?.warn?.(`[dsh-magpie] could not register provider "magpie" (already wired?): ${error.message}`)
    }
  } else {
    ctx.logger?.info?.('[dsh-magpie] registerProvider is off; automatic "magpie" provider not registered')
  }
  if (config.autostart && isLoopback(config.gatewayUrl)) {
    sidecar.ensure().catch((error) => ctx.logger?.warn?.(`[dsh-magpie] sidecar start failed: ${error.message}`))
  }
  if (config.web && config.webProxy && isLoopback(config.gatewayUrl) && typeof ctx.inject === 'function') {
    ctx.inject(['webServer'], (webCtx) => {
      webCtx.effect(
        () => webCtx.webServer.register({
          kind: 'prefix',
          path: config.webProxyPath,
          handler: webProxyHandler(config, sidecar, ctx.logger ?? console),
        }),
        'dsh-magpie: management page proxy',
      )
      ctx.logger?.info?.(
        `[dsh-magpie] management page also at ${config.webProxyPath}/ on this dsh origin `
        + `(${config.webEmbedKey ? 'server-side auto sign-in' : 'manual sign-in'}; web key in ${join(config.stateDir, 'web-key')})`,
      )
    })
    if (typeof ctx.on === 'function') {
      // Hand the Settings page (client.js) only the panel path. The
      // web key stays server-side: with webEmbedKey on, the proxy
      // signs in itself; with it off, the user pastes the key into
      // magpie's Sign in form. No secret reaches the boot page.
      ctx.on('webserver/index-inject', (table) => {
        try {
          table.push({
            kind: 'global',
            name: '__DSH_MAGPIE__',
            value: { path: `${config.webProxyPath}/`, autoLogin: config.webEmbedKey },
          })
        } catch (error) {
          ctx.logger?.warn?.(`[dsh-magpie] could not inject panel path: ${error.message}`)
        }
      })
    }
  }
  // DSH Go native panel (dshGo manifest, panel id "magpie"): drawn by the app's
  // own view widgets (view v2 inputs + actions), so Magpie shows up under
  // 全部功能 › 插件 even when the app's web-island seats fall back to
  // 「在网页版打开」. It adds a provider through magpie's CLI in the plugin's
  // isolated config (HOME / XDG_CONFIG_HOME under stateDir) and lists the
  // providers and the /v1/models catalog. The management page stays in DSH Web.
  if (typeof ctx.inject === 'function') {
    ctx.inject(['dshGo'], (goCtx) => {
      const dshGo = goCtx.dshGo
      const PRESETS = [
        ['deepseek', 'DeepSeek'],
        ['openai', 'OpenAI'],
        ['anthropic', 'Anthropic'],
        ['google', 'Google Gemini'],
        ['xai', 'xAI'],
        ['moonshot', 'Kimi (moonshot)'],
        ['moonshot-cn', 'Kimi China (moonshot-cn)'],
        ['kimi-code', 'Kimi Code'],
        ['zhipu', 'Zhipu GLM'],
        ['zai', 'Z.ai'],
        ['minimax', 'MiniMax'],
        ['stepfun', 'StepFun'],
        ['xiaomi', 'Xiaomi MiMo'],
        ['longcat', 'LongCat'],
        ['baidu-qianfan', 'Baidu Qianfan'],
        ['tencent-cloud', 'Tencent Cloud'],
        ['custom', '自定义（名称 + 接口地址）'],
      ]
      const PRESET_IDS = new Set(PRESETS.map(([id]) => id))
      const panel = { tone: 'info', status: '就绪' }
      const subscribers = new Set()
      const push = (data) => {
        for (const emit of [...subscribers]) {
          try { emit(data) } catch { subscribers.delete(emit) }
        }
      }
      const providersFile = join(config.stateDir, 'config', 'magpie', 'providers.json')
      const readProviders = async () => {
        try {
          const raw = JSON.parse(await readFile(providersFile, 'utf8'))
          return Array.isArray(raw?.providers)
            ? raw.providers.filter((p) => p && typeof p.id === 'string')
            : []
        } catch { return [] }
      }
      const fetchModels = async () => {
        try {
          const res = await fetch(`${config.gatewayUrl}/v1/models`, {
            headers: sidecar.headers(),
            signal: AbortSignal.timeout(4000),
          })
          if (!res.ok) return []
          const body = await res.json()
          const rows = Array.isArray(body?.data) ? body.data : Array.isArray(body?.models) ? body.models : []
          return rows.filter((row) => row && typeof row.id === 'string')
        } catch { return [] }
      }
      let usageCache = { at: 0, lines: [] }
      const readUsage = async () => {
        if (Date.now() - usageCache.at < 60000) return usageCache.lines
        try {
          const binary = await cliBinary()
          const result = await runCli(binary, ['usage', 'today'], 20000)
          const text = tidy(result.stdout) || tidy(result.stderr)
          usageCache = { at: Date.now(), lines: text.split('\n').map((l) => l.trim()).filter(Boolean).slice(0, 20) }
        } catch { usageCache = { at: Date.now(), lines: [] } }
        return usageCache.lines
      }
      const readGroups = async () => {
        try {
          const raw = JSON.parse(await readFile(providersFile, 'utf8'))
          return Array.isArray(raw?.groups) ? raw.groups.filter((g) => g && typeof g.id === 'string') : []
        } catch { return [] }
      }
      const parseUsage = (lines) => {
        const items = []
        let section = ''
        for (const raw of lines) {
          const line = raw.replace(/\s+/g, ' ').trim()
          if (!line || line.startsWith('/') || line.includes('magpie-plugin')) continue
          if (/^(agents|models|accounts|keys|providers)$/i.test(line)) { section = line.toLowerCase(); continue }
          if (/tokens today/i.test(line)) {
            items.push({ title: line.replace(/\s*tokens today/i, ' tokens'), subtitle: '今日总量' })
            continue
          }
          if (/^in\s/i.test(line)) { items.push({ title: line, subtitle: '输入 / 输出 / 缓存' }); continue }
          if (section === 'models') { items.push({ title: line, subtitle: '模型用量' }); continue }
          if (section === 'accounts') { items.push({ title: line, subtitle: '账号用量' }); continue }
          if (section === 'agents') continue
          items.push({ title: line })
        }
        return items.slice(0, 12)
      }
      const snapshot = async () => {
        const up = await sidecar.gatewayUp(2000).catch(() => false)
        const providers = await readProviders()
        const groups = await readGroups()
        const usage = await readUsage()
        const models = up ? await fetchModels() : []
        return {
          tone: panel.tone,
          status: panel.status,
          gateway: up ? '在线' : '未就绪',
          gatewayUrl: config.gatewayUrl,
          providerCount: String(providers.length),
          modelCount: up ? String(models.length) : '—',
          providers: providers.slice(0, 12).map((p) => ({
            title: String(p.name || p.id),
            subtitle: [p.preset ? '预设' : '自定义', typeof p.chat === 'string' ? p.chat : ''].filter(Boolean).join(' · '),
            trailing: String(p.id),
          })),
          models: models.slice(0, 30).map((row) => ({
            title: String(row.id),
            ...(typeof row.owned_by === 'string' && row.owned_by ? { subtitle: row.owned_by } : {}),
          })),
          // Inputs keep their own drafts in the app; this only seeds the select.
          // The API key is deliberately absent: it never travels back to the app.
          groups: groups.slice(0, 20).map((g) => ({
            title: String(g.name || g.id),
            subtitle: Array.isArray(g.members) ? g.members.map(String).join(', ') : '',
            trailing: 'group/' + String(g.id),
          })),
          usage: parseUsage(usage),
          form: { kind: 'deepseek', name: '', url: '', models: '' },
          manage: { id: '', op: 'on', confirm: '' },
          group: { name: '', models: '', routing: 'order' },
        }
      }
      const cliBinary = async () => {
        if (config.binaryPath && (await exists(config.binaryPath))) return config.binaryPath
        const local = join(config.stateDir, 'bin', process.platform === 'win32' ? 'magpie.exe' : 'magpie')
        if (await exists(local)) return local
        return 'magpie'
      }
      const cliEnv = () => {
        const home = join(config.stateDir, 'home')
        const cfgHome = join(config.stateDir, 'config')
        return {
          ...process.env,
          HOME: home,
          XDG_CONFIG_HOME: cfgHome,
          APPDATA: cfgHome,
          LOCALAPPDATA: cfgHome,
          USERPROFILE: home,
          ...(config.noAccounts ? { MAGPIE_NO_ACCOUNTS: '1' } : {}),
          DO_NOT_TRACK: '1',
        }
      }
      const runCli = (binary, args, timeoutMs = 60000) => new Promise((resolve) => {
        let stdout = ''
        let stderr = ''
        let settled = false
        let child
        let timer
        const done = (code) => {
          if (settled) return
          settled = true
          if (timer) clearTimeout(timer)
          resolve({ code, stdout, stderr })
        }
        try {
          child = spawn(binary, args, { env: cliEnv(), stdio: ['ignore', 'pipe', 'pipe'] })
        } catch (error) {
          resolve({ code: -1, stdout, stderr: String(error?.message ?? error) })
          return
        }
        timer = setTimeout(() => {
          try { child.kill('SIGKILL') } catch { /* already gone */ }
          done(-2)
        }, timeoutMs)
        timer.unref?.()
        child.stdout?.on('data', (chunk) => { if (stdout.length < 20000) stdout += String(chunk) })
        child.stderr?.on('data', (chunk) => { if (stderr.length < 20000) stderr += String(chunk) })
        child.on('error', (error) => { stderr += (stderr ? '\n' : '') + String(error?.message ?? error); done(-1) })
        child.on('close', (code) => done(typeof code === 'number' ? code : -1))
      })
      const tidy = (text) => String(text ?? '').replace(/\u001b\[[0-9;]*m/g, '').trim()
      const scrub = (text, secret) => {
        let out = String(text ?? '')
        if (secret && secret.length >= 3) out = out.split(secret).join('***')
        return out
      }
      const readForm = (event) => {
        const values = event && event.value && typeof event.value === 'object' && event.value.values
          ? event.value.values
          : {}
        const pick = (name) => (typeof values[name] === 'string' ? values[name] : '').trim()
        return {
          kind: pick('data.form.kind'),
          key: pick('data.form.key'),
          name: pick('data.form.name'),
          url: pick('data.form.url'),
          models: pick('data.form.models'),
        }
      }
      const view = () => ({
        v: 2,
        type: 'stack',
        children: [
          { type: 'callout', tone: { $: 'data.tone' }, text: { $: 'data.status' } },
          {
            type: 'keyValue',
            items: [
              { label: '网关', value: { $: 'data.gateway' } },
              { label: '地址', value: { $: 'data.gatewayUrl' } },
              { label: '供应商', value: { $: 'data.providerCount' } },
              { label: '模型', value: { $: 'data.modelCount' } },
              { label: '插件版本', value: PLUGIN_VERSION },
            ],
          },
          { type: 'text', text: '添加渠道' },
          {
            type: 'form',
            submit: 'addProvider',
            submitLabel: '添加并刷新',
            children: [
              {
                type: 'select',
                label: '渠道类型',
                bind: 'data.form.kind',
                options: PRESETS.map(([value, label]) => ({ label, value })),
                required: true,
              },
              {
                type: 'textField',
                label: '自定义名称（选「自定义」时必填）',
                bind: 'data.form.name',
                placeholder: '例如 my-gateway',
                maxLength: 64,
              },
              {
                type: 'textField',
                label: '接口地址（选「自定义」时必填）',
                bind: 'data.form.url',
                placeholder: 'https://api.example.com/v1',
                maxLength: 500,
              },
              {
                type: 'textField',
                label: 'API Key',
                bind: 'data.form.key',
                placeholder: 'sk-…',
                maxLength: 500,
                required: true,
              },
              {
                type: 'textField',
                label: '模型列表（自定义可选，逗号分隔）',
                bind: 'data.form.models',
                placeholder: 'model-a,model-b',
                maxLength: 1000,
              },
            ],
          },
          {
            type: 'actions',
            items: [
              { label: '刷新', icon: 'refresh', action: 'refresh' },
              { label: '检查并更新插件', action: 'selfUpdate' },
            ],
          },
          { type: 'text', text: '管理渠道（启用 / 停用 / 删除）' },
          {
            type: 'form',
            submit: 'manageProvider',
            submitLabel: '执行',
            children: [
              {
                type: 'textField',
                label: '供应商 id（见下方列表右侧）',
                bind: 'data.manage.id',
                placeholder: '例如 deepseek',
                maxLength: 64,
                required: true,
              },
              {
                type: 'select',
                label: '操作',
                bind: 'data.manage.op',
                options: [
                  { label: '启用', value: 'on' },
                  { label: '停用（保留配置，请求不再走它）', value: 'off' },
                  { label: '删除渠道', value: 'rm' },
                ],
                required: true,
              },
              {
                type: 'textField',
                label: '删除时再填一遍 id 确认',
                bind: 'data.manage.confirm',
                maxLength: 64,
              },
            ],
          },
          { type: 'text', text: '建路由组' },
          {
            type: 'form',
            submit: 'addGroup',
            submitLabel: '创建路由组',
            children: [
              {
                type: 'textField',
                label: '路由组名称',
                bind: 'data.group.name',
                placeholder: '例如 daily-coding',
                maxLength: 64,
                required: true,
              },
              {
                type: 'textField',
                label: '成员模型（逗号分隔，provider/model）',
                bind: 'data.group.models',
                placeholder: 'deepseek/deepseek-flash,workbuddy/fast-model',
                maxLength: 1000,
                required: true,
              },
              {
                type: 'select',
                label: '路由方式',
                bind: 'data.group.routing',
                options: [
                  { label: '按顺序（order）', value: 'order' },
                  { label: '智能（smart）', value: 'smart' },
                  { label: '按用量（usage）', value: 'usage' },
                  { label: '轮换（rotate）', value: 'rotate' },
                  { label: '节奏（pace）', value: 'pace' },
                ],
                required: true,
              },
            ],
          },
          { type: 'text', text: '今日用量' },
          { type: 'list', items: { $: 'data.usage' } },
          { type: 'text', text: '路由组' },
          { type: 'list', items: { $: 'data.groups' } },
          { type: 'text', text: '已添加的供应商' },
          { type: 'list', items: { $: 'data.providers' } },
          { type: 'text', text: '可用模型（/v1/models）' },
          { type: 'list', items: { $: 'data.models' } },
        ],
      })
      dshGo.panel('magpie', {
        view,
        data: (_scope, emit) => {
          subscribers.add(emit)
          let stopped = false
          let busy = false
          let timer
          const tick = async () => {
            if (stopped || busy) return
            busy = true
            try {
              const data = await snapshot()
              if (!stopped) emit(data)
            } catch { /* leave the last snapshot on screen */ }
            finally { busy = false }
          }
          void tick()
          timer = setInterval(tick, 15000)
          timer.unref?.()
          return () => {
            stopped = true
            clearInterval(timer)
            subscribers.delete(emit)
          }
        },
        actions: {
          addProvider: (_scope, event) => {
            const f = readForm(event)
            const fail = (message) => {
              panel.tone = 'bad'
              panel.status = message
              return { patch: { form: { key: '' } }, refresh: true, toast: '添加失败' }
            }
            if (!f.kind || !PRESET_IDS.has(f.kind)) return fail('请选择渠道类型')
            if (!f.key) return fail('请填写 API Key')
            const args = []
            let label
            if (f.kind === 'custom') {
              if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(f.name)) {
                return fail('自定义渠道的名称需为字母、数字、. _ - 组成（最多 64 字符）')
              }
              if (!/^https?:\/\//i.test(f.url)) return fail('自定义渠道需要以 http(s):// 开头的接口地址')
              const models = f.models.split(/[\s,]+/).filter(Boolean).join(',')
              args.push('provider', 'add', f.name, `url=${f.url}`, `key=${f.key}`)
              if (models) args.push(`models=${models}`)
              label = f.name
            } else {
              args.push('provider', 'add', f.kind, f.key)
              label = f.kind
            }
            panel.tone = 'info'
            panel.status = `正在添加 ${label} …`
            void (async () => {
              try {
                const binary = await cliBinary()
                const result = await runCli(binary, args)
                const out = scrub(tidy(result.stdout), f.key)
                const err = scrub(tidy(result.stderr), f.key)
                if (result.code === 0) {
                  const lines = [...out.split('\n'), ...err.split('\n')].map((l) => l.trim()).filter(Boolean)
                  const okLine = lines.find((l) => l.startsWith('✓')) || lines[0] || `已添加 ${label}`
                  const warnings = lines.filter((l) => l.startsWith('!'))
                  panel.tone = warnings.length ? 'warn' : 'good'
                  panel.status = [okLine, ...warnings].join('\n').slice(0, 1500)
                } else {
                  panel.tone = 'bad'
                  panel.status = (err || out || `magpie 退出码 ${result.code}`).slice(0, 4000)
                }
              } catch (error) {
                panel.tone = 'bad'
                panel.status = scrub(String(error?.message ?? error), f.key).slice(0, 4000)
              }
              push(await snapshot())
            })()
            return { patch: { form: { key: '' } }, refresh: true, toast: `正在添加 ${label}…` }
          },
          manageProvider: (_scope, event) => {
            const values = event?.value?.values ?? {}
            const pick = (n) => (typeof values[n] === 'string' ? values[n] : '').trim()
            const id = pick('data.manage.id')
            const op = pick('data.manage.op')
            const confirm = pick('data.manage.confirm')
            const fail = (message) => {
              panel.tone = 'bad'
              panel.status = message
              return { refresh: true, toast: '操作失败' }
            }
            if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(id)) return fail('请填写正确的供应商 id')
            if (!['on', 'off', 'rm'].includes(op)) return fail('请选择操作')
            if (op === 'rm' && confirm !== id) return fail('删除需在确认框再填一遍供应商 id')
            const label = { on: '启用', off: '停用', rm: '删除' }[op]
            panel.tone = 'info'
            panel.status = `正在${label} ${id} …`
            void (async () => {
              try {
                const binary = await cliBinary()
                const result = await runCli(binary, ['provider', op, id])
                const out = tidy(result.stdout)
                const err = tidy(result.stderr)
                if (result.code === 0) {
                  panel.tone = 'good'
                  panel.status = (out || err || `已${label} ${id}`).slice(0, 1500)
                } else {
                  panel.tone = 'bad'
                  panel.status = (err || out || `magpie 退出码 ${result.code}`).slice(0, 4000)
                }
              } catch (error) {
                panel.tone = 'bad'
                panel.status = String(error?.message ?? error).slice(0, 4000)
              }
              usageCache = { at: 0, lines: [] }
              push(await snapshot())
            })()
            return { patch: { manage: { confirm: '' } }, refresh: true, toast: `正在${label} ${id}…` }
          },
          addGroup: (_scope, event) => {
            const values = event?.value?.values ?? {}
            const pick = (n) => (typeof values[n] === 'string' ? values[n] : '').trim()
            const name = pick('data.group.name')
            const models = pick('data.group.models').split(/[\s,]+/).filter(Boolean)
            const routing = pick('data.group.routing') || 'order'
            const fail = (message) => {
              panel.tone = 'bad'
              panel.status = message
              return { refresh: true, toast: '创建失败' }
            }
            if (!name || name.length > 64) return fail('请填写路由组名称')
            if (!models.length || models.some((m) => !/^[A-Za-z0-9][A-Za-z0-9._/-]*$/.test(m))) {
              return fail('成员模型需为 provider/model，逗号分隔')
            }
            if (!['order', 'smart', 'usage', 'rotate', 'pace'].includes(routing)) return fail('请选择路由方式')
            panel.tone = 'info'
            panel.status = `正在创建路由组 ${name} …`
            void (async () => {
              try {
                const binary = await cliBinary()
                const result = await runCli(binary, ['group', 'add', name, `models=${models.join(',')}`, `routing=${routing}`])
                const out = tidy(result.stdout)
                const err = tidy(result.stderr)
                if (result.code === 0) {
                  panel.tone = 'good'
                  panel.status = (out || err || `已创建路由组 ${name}`).slice(0, 1500)
                } else {
                  panel.tone = 'bad'
                  panel.status = (err || out || `magpie 退出码 ${result.code}`).slice(0, 4000)
                }
              } catch (error) {
                panel.tone = 'bad'
                panel.status = String(error?.message ?? error).slice(0, 4000)
              }
              push(await snapshot())
            })()
            return { refresh: true, toast: `正在创建路由组 ${name}…` }
          },
          selfUpdate: () => {
            panel.tone = 'info'
            panel.status = '正在检查插件更新 …'
            void (async () => {
              try {
                const repo = 'BUSHUNWOX/dsh-magpie'
                const headers = { accept: 'application/vnd.github+json', 'user-agent': `dsh-magpie/${PLUGIN_VERSION}` }
                const relRes = await fetch(`https://api.github.com/repos/${repo}/releases/latest`, { headers, signal: AbortSignal.timeout(15000) })
                if (!relRes.ok) throw new Error(`GitHub 查询失败 HTTP ${relRes.status}`)
                const rel = await relRes.json()
                const tag = String(rel.tag_name || '')
                const latest = tag.replace(/^v/, '')
                if (!latest || !isNewerVersion(latest, PLUGIN_VERSION)) {
                  panel.tone = 'good'
                  panel.status = `已是最新版 v${PLUGIN_VERSION}`
                  push(await snapshot())
                  return
                }
                const files = ['index.js', 'client.js', 'package.json', 'cordis.patch.yml', 'README.md', 'LICENSE']
                const contents = {}
                for (const file of files) {
                  const res = await fetch(`https://raw.githubusercontent.com/${repo}/${tag}/${file}`, { headers, signal: AbortSignal.timeout(30000) })
                  if (!res.ok) throw new Error(`下载 ${file} 失败 HTTP ${res.status}`)
                  contents[file] = await res.text()
                }
                const pkg = JSON.parse(contents['package.json'])
                if (pkg.name !== 'dsh-magpie' || pkg.version !== latest) throw new Error('下载的 package.json 版本与 Release 不一致，已中止')
                if (!contents['index.js'].includes('dshGo')) throw new Error('下载的 index.js 不完整，已中止')
                const selfDir = dirname(fileURLToPath(import.meta.url))
                const backupDir = join(config.stateDir, `backup-${PLUGIN_VERSION}`)
                await mkdir(backupDir, { recursive: true })
                for (const file of files) {
                  try { await writeFile(join(backupDir, file), await readFile(join(selfDir, file))) } catch { /* new file */ }
                }
                for (const file of files) {
                  const tmp = join(selfDir, `.${file}.tmp`)
                  await writeFile(tmp, contents[file])
                  await rename(tmp, join(selfDir, file))
                }
                panel.tone = 'good'
                panel.status = `已更新到 v${latest}（旧版备份在 ${backupDir}）。重启 dsh 后生效。`
              } catch (error) {
                panel.tone = 'bad'
                panel.status = `更新失败：${String(error?.message ?? error)}`.slice(0, 2000)
              }
              push(await snapshot())
            })()
            return { refresh: true, toast: '正在检查更新…' }
          },
          refresh: async () => {
            usageCache = { at: 0, lines: [] }
            return { refresh: true, toast: 'Magpie 状态已刷新' }
          },
        },
      })
    })
  }
  ctx.effect(() => () => sidecar.dispose())
}

export default { name, inject, apply }
