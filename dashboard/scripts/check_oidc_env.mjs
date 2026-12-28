const required = [
  'VITE_OIDC_ISSUER_URL',
  'VITE_OIDC_CLIENT_ID',
  'VITE_OIDC_REDIRECT_URI',
  'VITE_OIDC_API_AUDIENCE',
]

const missing = required.filter((k) => !process.env[k] || process.env[k].trim() === '')
if (missing.length > 0) {
  console.error(`OIDC preflight: missing required configuration: ${missing.join(', ')}`)
  process.exit(1)
}
console.log('OIDC preflight: all required public OIDC settings are present.')
