# Local Keycloak OIDC Setup (Working Alpha Dev Only)

- **Image:** `quay.io/keycloak/keycloak:26.8.4` (`infra/keycloak/docker-compose.keycloak.yml`)
- **Bind Address:** `127.0.0.1:8080` (localhost-only)
- **Realm:** `otsoc-dev` (`infra/keycloak/otsoc-dev-realm.json`)
- **Public SPA Client:** `otsoc-dashboard` (`standardFlowEnabled: true`, `pkce.code.challenge.method: S256`, `redirectUris: ["http://127.0.0.1:5173/callback"]`, `webOrigins: ["http://127.0.0.1:5173"]`, audience mapper `otsoc-api`)
- **Issuer:** `http://127.0.0.1:8080/realms/otsoc-dev`
- **JWKS:** `http://127.0.0.1:8080/realms/otsoc-dev/protocol/openid-connect/certs`

## Startup & Shutdown
- Copy `.env.keycloak.example` to `.env.keycloak.local` (gitignored) and set local passwords.
- Start: `docker compose -f infra/keycloak/docker-compose.keycloak.yml up -d --wait`
- Stop: `docker compose -f infra/keycloak/docker-compose.keycloak.yml down`
