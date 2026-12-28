// In-memory OAuth 2.0 Authorization Code + PKCE client (no localStorage token persistence).

let inMemoryAccessToken: string | null = null
let pendingState: string | null = null
let pendingNonce: string | null = null
let pendingVerifier: string | null = null

export function getAccessToken(): string | null {
  return inMemoryAccessToken
}

export function setAccessToken(token: string | null): void {
  inMemoryAccessToken = token
}

export function logoutOIDC(): void {
  inMemoryAccessToken = null
  pendingState = null
  pendingNonce = null
  pendingVerifier = null
}

function base64UrlEncode(bytes: Uint8Array): string {
  let str = ''
  for (const b of bytes) str += String.fromCharCode(b)
  return btoa(str).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '')
}

export async function generatePKCEPair(): Promise<{ verifier: string; challenge: string }> {
  const buf = new Uint8Array(32)
  crypto.getRandomValues(buf)
  const verifier = base64UrlEncode(buf)
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(verifier))
  const challenge = base64UrlEncode(new Uint8Array(digest))
  return { verifier, challenge }
}

export async function buildAuthorizeURL(cfg: {
  authorizeEndpoint: string
  clientId: string
  redirectUri: string
  audience: string
  scope?: string
}): Promise<string> {
  const { verifier, challenge } = await generatePKCEPair()
  const stateBytes = new Uint8Array(16)
  const nonceBytes = new Uint8Array(16)
  crypto.getRandomValues(stateBytes)
  crypto.getRandomValues(nonceBytes)
  pendingVerifier = verifier
  pendingState = base64UrlEncode(stateBytes)
  pendingNonce = base64UrlEncode(nonceBytes)
  if (typeof sessionStorage !== 'undefined') {
    sessionStorage.setItem('oidc_pkce_tx', JSON.stringify({ state: pendingState, nonce: pendingNonce, verifier: pendingVerifier }))
  }

  const params = new URLSearchParams({
    response_type: 'code',
    client_id: cfg.clientId,
    redirect_uri: cfg.redirectUri,
    scope: cfg.scope ?? 'openid profile email',
    audience: cfg.audience,
    state: pendingState,
    nonce: pendingNonce,
    code_challenge: challenge,
    code_challenge_method: 'S256',
  })
  return `${cfg.authorizeEndpoint}?${params.toString()}`
}

export function validateCallbackState(returnedState: string | null): boolean {
  return Boolean(pendingState && returnedState && returnedState === pendingState)
}

export function getPendingVerifier(): string | null {
  return pendingVerifier
}

export async function exchangeAuthorizationCode(cfg: {
  tokenEndpoint: string
  clientId: string
  redirectUri: string
  code: string
  returnedState: string | null
}): Promise<string> {
  let txState = pendingState
  let txVerifier = pendingVerifier
  if (typeof sessionStorage !== 'undefined') {
    const raw = sessionStorage.getItem('oidc_pkce_tx')
    sessionStorage.removeItem('oidc_pkce_tx')
    if (raw) {
      const parsed = JSON.parse(raw) as { state?: string; verifier?: string }
      txState = parsed.state ?? txState
      txVerifier = parsed.verifier ?? txVerifier
    }
  }
  if (!txState || !cfg.returnedState || cfg.returnedState !== txState || !txVerifier) {
    throw new Error('Invalid or missing OIDC callback state/verifier')
  }
  const body = new URLSearchParams({
    grant_type: 'authorization_code',
    client_id: cfg.clientId,
    redirect_uri: cfg.redirectUri,
    code: cfg.code,
    code_verifier: txVerifier,
  })
  const res = await fetch(cfg.tokenEndpoint, {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body: body.toString(),
  })
  if (!res.ok) {
    throw new Error(`OIDC token exchange failed: HTTP ${res.status}`)
  }
  const data = (await res.json()) as { access_token?: string }
  if (!data.access_token) {
    throw new Error('OIDC token response missing access_token')
  }
  setAccessToken(data.access_token)
  return data.access_token
}
