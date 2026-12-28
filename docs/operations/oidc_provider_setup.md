# OIDC Identity Provider Setup Guide (Working Alpha / Dashboard)

## 1. Identity Provider Client Registration
Provision a **Public SPA** client in your OIDC Identity Provider:
- **Client Type:** Public (no client secret in browser code)
- **Grant Type:** `authorization_code`
- **PKCE Method:** `S256` (required)
- **Redirect URI:** `http://127.0.0.1:5173/callback`
- **Post-Logout Redirect URI:** `http://127.0.0.1:5173/`
- **Allowed Web Origin (CORS):** `http://127.0.0.1:5173`
- **Required Scopes:** `openid profile email`
- **API Audience:** `otsoc-api`

## 2. Backend Environment (`server/cmd/api`)
- `OIDC_ISSUER_URL=<your-idp-issuer-url>`
- `OIDC_AUDIENCE=otsoc-api`
- `OIDC_JWKS_URL=<your-idp-jwks-url>`
- Register the operator subject in PostgreSQL `operators` with `PermEventsRead` (and `PermAdminManage` for write/approval workflows) mapped to the authorized `tenant_id`.

## 3. Frontend Environment (`dashboard/`)
- `VITE_API_BASE_URL=https://127.0.0.1:8443`
- `VITE_OIDC_ISSUER_URL=<your-idp-issuer-url>`
- `VITE_OIDC_CLIENT_ID=<your-public-spa-client-id>`
- `VITE_OIDC_REDIRECT_URI=http://127.0.0.1:5173/callback`
- `VITE_OIDC_API_AUDIENCE=otsoc-api`
