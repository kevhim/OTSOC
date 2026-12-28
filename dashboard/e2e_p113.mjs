import assert from 'node:assert/strict'
import { chromium } from 'playwright'

const url = process.env.DASHBOARD_URL || 'http://127.0.0.1:5173/'
const browser = await chromium.launch({
  executablePath: 'C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe',
  headless: true,
})

try {
  const context = await browser.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [
      {
        origin: 'https://127.0.0.1:8443',
        certPath: '../scratch/certs/agent.crt',
        keyPath: '../scratch/certs/agent.key',
      },
    ],
  })
  const page = await context.newPage()
  await page.goto(url, { waitUntil: 'domcontentloaded' })

  await page.getByRole('heading', { name: 'OT Context Engine' }).waitFor({ timeout: 5000 })

  // Verify SEARCH tab
  await page.getByRole('button', { name: 'SEARCH' }).click()
  const searchInput = page.getByLabel('Search query')
  await searchInput.waitFor({ timeout: 5000 })
  assert.equal(await searchInput.isVisible(), true)

  // Submit search and verify visible error banner when backend/auth is unavailable
  await searchInput.fill('modbus')
  await page.getByRole('button', { name: 'Search', exact: true }).click()
  const alertBanner = page.getByRole('alert')
  await alertBanner.waitFor({ timeout: 5000 })
  assert.equal(await alertBanner.isVisible(), true)

  // Verify INTELLIGENCE tab
  await page.getByRole('button', { name: 'INTELLIGENCE' }).click()
  const intelText = await page.locator('section[aria-label="OT Context Engine"]').innerText()
  assert.ok(intelText.includes('Matched At'))
  assert.ok(intelText.includes('Indicator'))
  assert.ok(intelText.includes('Event ID'))
  assert.ok(intelText.includes('Matched Value'))
  assert.ok(intelText.includes('Explanation'))

  // If Keycloak test credentials are provided, exercise real OIDC Authorization Code + PKCE login
  const kcUser = process.env.KC_TEST_OPERATOR_USERNAME
  const kcPass = process.env.KC_TEST_OPERATOR_PASSWORD
  if (kcUser && kcPass) {
    await page.getByRole('button', { name: 'Login (OIDC)' }).click()
    await page.waitForURL(/127\.0\.0\.1:8080\/realms\/otsoc-dev/, { timeout: 10000 })
    await page.locator('#username').fill(kcUser)
    await page.locator('#password').fill(kcPass)
    await page.locator('#kc-login').click()
    await page.waitForURL(/127\.0\.0\.1:5173/, { timeout: 10000 })
    await page.getByRole('button', { name: 'Logout' }).waitFor({ timeout: 10000 })

    // Switch tenant to ot-tenant and verify authenticated Search & Intelligence HTTP 200
    const intelPromise = page.waitForResponse(
      (r) => r.url().includes('/v1/ot/intelligence') && r.request().method() === 'GET' && r.url().includes('tenant_id=ot-tenant')
    )
    await page.locator('#tenant-input').fill('ot-tenant')
    const intelResp = await intelPromise
    assert.equal(intelResp.status(), 200)
    const intelJson = await intelResp.json()
    const intelMatches = Array.isArray(intelJson) ? intelJson : (intelJson.matches ?? [])
    const targetMatch = intelMatches.find((m) => m.match_id === 'a7763a62-74e6-5771-bbd5-17e39b0b9fee')
    assert.ok(targetMatch, 'Expected genuine ot-tenant match a7763a62-74e6-5771-bbd5-17e39b0b9fee in API response')
    assert.equal(targetMatch.indicator_id, 'ind-p113-dev-198-51-100-99')
    assert.equal(targetMatch.event_id, 'e1130000-0000-4000-8000-000000000001')

    await page.getByRole('button', { name: 'INTELLIGENCE' }).click()
    await page.getByText('ind-p113-dev-198-51-100-99').waitFor({ timeout: 5000 })
    await page.getByText('e1130000-0000-4000-8000-000000000001').waitFor({ timeout: 5000 })
    await page.getByText('198.51.100.99').waitFor({ timeout: 5000 })
    await page.screenshot({ path: '../docs/evidence/phase11/p11_3_intelligence_view.png', fullPage: true })

    await page.getByRole('button', { name: 'SEARCH' }).click()
    await page.getByLabel('Search query').fill('modbus')
    const [searchResp] = await Promise.all([
      page.waitForResponse((r) => r.url().includes('/v1/search') && r.url().includes('tenant_id=ot-tenant')),
      page.getByRole('button', { name: 'Search', exact: true }).click(),
    ])
    assert.equal(searchResp.status(), 200)
    const searchJson = await searchResp.json()
    assert.ok(Array.isArray(searchJson.events) && searchJson.events.length > 0, 'Expected genuine events in /v1/search response')
    const firstEventId = searchJson.events[0].event_id
    await page.getByText(firstEventId).waitFor({ timeout: 5000 })

    await page.getByLabel('Search query').fill('UNKNOWN')
    const [assetSearchResp] = await Promise.all([
      page.waitForResponse((r) => r.url().includes('/v1/search') && r.url().includes('tenant_id=ot-tenant') && r.url().includes('q=UNKNOWN')),
      page.getByRole('button', { name: 'Search', exact: true }).click(),
    ])
    assert.equal(assetSearchResp.status(), 200)
    const assetSearchJson = await assetSearchResp.json()
    assert.ok(
      Array.isArray(assetSearchJson.assets) && assetSearchJson.assets.some((a) => a.asset_id === '3ae7a476-bf9c-5750-bb9d-02093a7224ec'),
      'Expected genuine asset 3ae7a476-bf9c-5750-bb9d-02093a7224ec in /v1/search response'
    )
    await page.getByText('3ae7a476-bf9c-5750-bb9d-02093a7224ec').waitFor({ timeout: 5000 })

    await page.getByRole('button', { name: 'Logout' }).click()
    await page.getByRole('button', { name: 'Login (OIDC)' }).waitFor({ timeout: 5000 })
    console.log('Playwright E2E Keycloak OIDC Login + Search(200) + Intelligence(200) + Logout: PASS')
  }

  console.log('Playwright E2E P11.3 DOM verification: PASS')
} finally {
  await browser.close()
}
