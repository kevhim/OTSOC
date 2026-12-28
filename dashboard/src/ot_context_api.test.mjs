import assert from 'node:assert/strict'
import test from 'node:test'
import { buildAuthorizeURL, generatePKCEPair, getAccessToken, logoutOIDC, setAccessToken, validateCallbackState } from './auth_oidc.ts'
import { APPROVED_ASSET_TYPES, otUrl } from './ot_context_api.ts'

test('otUrl builds tenant-scoped endpoint URLs', () => {
  const url = otUrl('https://127.0.0.1:8443/', '/v1/ot/assets', 'ot-tenant', { limit: 50, offset: 0 })
  assert.equal(url, 'https://127.0.0.1:8443/v1/ot/assets?tenant_id=ot-tenant&limit=50&offset=0')
})

test('APPROVED_ASSET_TYPES matches schema constraint values', () => {
  assert.ok(APPROVED_ASSET_TYPES.includes('PLC'))
  assert.ok(APPROVED_ASSET_TYPES.includes('UNKNOWN'))
  assert.equal(APPROVED_ASSET_TYPES.length, 9)
})

test('otUrl builds search and intelligence endpoint URLs', () => {
  assert.equal(
    otUrl('https://127.0.0.1:8443', '/v1/search', 'ot-tenant', { q: 'modbus', limit: 20, offset: 0 }),
    'https://127.0.0.1:8443/v1/search?tenant_id=ot-tenant&q=modbus&limit=20&offset=0'
  )
  assert.equal(
    otUrl('https://127.0.0.1:8443', '/v1/ot/intelligence', 'ot-tenant', { limit: 50, offset: 0 }),
    'https://127.0.0.1:8443/v1/ot/intelligence?tenant_id=ot-tenant&limit=50&offset=0'
  )
})

test('OIDC PKCE generates S256 challenge, validates state, and clears in-memory token on logout', async () => {
  const { verifier, challenge } = await generatePKCEPair()
  assert.ok(verifier.length >= 32)
  assert.ok(challenge.length >= 32)
  assert.notEqual(verifier, challenge)

  const url = await buildAuthorizeURL({
    authorizeEndpoint: 'https://idp.example.local/authorize',
    clientId: 'otsoc-dashboard',
    redirectUri: 'http://127.0.0.1:5173/callback',
    audience: 'otsoc-api',
  })
  const parsed = new URL(url)
  assert.equal(parsed.searchParams.get('code_challenge_method'), 'S256')
  assert.equal(validateCallbackState(parsed.searchParams.get('state')), true)
  assert.equal(validateCallbackState('tampered-state'), false)

  setAccessToken('test-ephemeral-token')
  assert.equal(getAccessToken(), 'test-ephemeral-token')
  logoutOIDC()
  assert.equal(getAccessToken(), null)
})
